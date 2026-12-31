# ADR-005: Capability-runtime generation pinning and garbage collection

- Status: proposed
- Date: 2026-12-07
- Owners: architect, security
- Related: ADR-004, T-209, T-211

## Context

ADR-004 makes replacement transactional by publishing a new active digest while retaining older immutable generations. The store's per-version lock protects pointer lookup, activation, migration, and removal. It does not protect the lifetime of a consumer after `Get` returns.

A consumer can resolve generation A, release the short-lived version lock, and continue executing from A while a later replacement activates B. Deleting A because it is no longer named by `active.json` would invalidate that consumer. Age-based retention is not proof of quiescence.

The Xiron Engine plugin resolves installed directories and creates process/WASM adapters. Process runtimes may outlive one invocation and are managed by the runtime host. A generation pin must therefore cover the actual resource lifetime, not only the lookup call.

## Decision

Do not delete inactive generations as part of Install, Replace, Remove, startup reconciliation, or periodic background work. Keep old generations until an explicit, crash-safe pin protocol is implemented and validated on Unix and Windows.

The intended protocol is a persistent per-generation OS lock:

- Pin key: a stable hash of the canonical `(type, version, digest)` tuple.
- Lock file: `<store>/.pins/<key>.lock`, outside version directories so deleting a version cannot unlink a held lock.
- Consumers acquire a shared/read pin before using a generation and retain the handle until the adapter/runtime can no longer access that generation.
- Garbage collection acquires the per-version lock first, confirms the candidate is not active, then attempts the generation pin exclusively and non-blockingly. A busy pin means “in use”; skip it.
- Keep lock files permanently. Unlinking a lock file while another process holds it can create two independent lock inodes and invalidate mutual exclusion.
- Use one global lock order everywhere: version lock, then generation pin. Do not acquire them in reverse order.
- `Remove` must use the same pin check and return a typed in-use error rather than recursively deleting pinned generations.

The lock primitive should be shared by the application store and Xiron Engine without introducing an application-module dependency into Xiron Engine Put the cross-platform primitive in the shared module (or a narrowly scoped shared subpackage), with Unix shared/exclusive flock and Windows shared/exclusive LockFileEx semantics. Keep metadata validation and generation enumeration in the application store.

## Consumer lifecycle requirement

A pin is valid only while every process that can use the artifact is covered by it. Holding a pin only in the Xiron Engine manager is insufficient if a child process runtime can survive a manager crash.

Before enabling GC, process-runtime containment must guarantee one of these equivalent outcomes on each supported OS:

1. the runtime child cannot outlive the Xiron Engine process that owns the pin (for example, Unix parent-death/process-group handling and Windows Job Object kill-on-close); or
2. the child inherits/owns a pin handle that remains held until the child exits.

The implementation must prove this for abrupt termination, not only graceful shutdown. WASM execution is in-process and can use an adapter-lifetime pin.

If a platform cannot guarantee consumer lifetime, GC must remain disabled there. Do not substitute a lease TTL or mtime heuristic for proof of quiescence.

## API direction

Keep ordinary metadata lookup distinct from a pinned runtime acquisition:

```go
type GenerationPin interface {
    Installed() *Installed
    Close() error
}

func (s *FileassemblyStore) Acquire(
    ctx context.Context,
    typ, version string,
) (GenerationPin, error)

func (s *FileassemblyStore) Collect(
    ctx context.Context,
    typ, version string,
    opts CollectOptions,
) (CollectResult, error)
```

The acquisition sequence is atomic with respect to activation and collection:

1. acquire the version lock;
2. resolve the authoritative active digest;
3. acquire the shared pin for that exact digest;
4. verify the digest directory and install record while still holding the version lock;
5. release the version lock and return the pin.

Collection holds the version lock for the candidate decision, never considers the active digest, and deletes a candidate only after obtaining its exclusive pin. It should report deleted, retained-active, retained-in-use, invalid, and failed candidates separately. Default CLI behavior should be dry-run; destructive collection requires an explicit apply flag.

## Crash and migration behavior

- Kernel-managed locks release automatically when the last owning handle closes or the process exits.
- Lock files remain on disk and are not stale state; their presence does not mean a generation is pinned.
- If a process dies but leaves a child runtime alive, the consumer-lifecycle requirement is violated and GC must not be enabled until process containment or child-owned pins fix it.
- Legacy digest paths are canonicalized before pin-key generation. The digest stored in records remains the canonical `sha256:<hex>` value.
- Corrupt pointers, malformed records, path traversal, reparse points, and ambiguous legacy layouts fail closed and are never GC candidates.

## Required validation

- Shared and exclusive pin acquisition across multiple processes on Linux and Windows.
- Pin acquisition racing with Replace and Collect; no consumer receives a deleted generation.
- Long-lived process and WASM adapters retain their generation pins until close.
- SIGKILL/TerminateProcess of the manager with a child runtime: prove the child is terminated or independently retains the pin.
- PID reuse, container PID namespaces, and process identity uncertainty never cause premature reclamation.
- GC interruption at every deletion boundary is idempotent and cannot delete the active generation.
- Remove refuses pinned generations; replacement continues to activate without waiting for old readers.
- Full workspace race tests, standalone module integrity, flagship tests, and the complete development script.

## Consequences

- Disk use can grow until explicit collection is run. This is intentional and preferable to invalidating a live runtime.
- GC is a separate lifecycle feature, not a side effect of replacement.
- T-211 remains planned until process containment and cross-platform pin semantics are implemented and tested.

## Implementation note — process lifecycle hardening

The process provider now terminates Unix process groups on ordinary cancellation and legacy execution timeout, and it reaps pooled workers through `exec.Cmd.Wait`. This is useful shutdown hardening but is not proof of process-tree containment after an abrupt Xiron Engine crash: process groups have no parent-death semantics, and a descendant can escape its group. Windows remains direct-child-only pending safe Job Object assignment and lifecycle tests.

Accordingly, this note does not relax the ADR's collection gate. Consumer pins and generation GC remain disabled until every supported platform has a proven crash-safe containment or independent child-held pin strategy.


## Verification evidence — abrupt parent termination

The Linux process-provider suite includes a negative conformance test that kills the Xiron Engine-like parent with SIGKILL after it launches a worker process group. The worker and a shell-launched descendant are expected to remain alive, demonstrating that process-group isolation alone does not provide parent-death cleanup. The test cleans up the orphaned group after asserting the behavior.

This test documents the current boundary; it is not a containment mechanism. Generation pins must remain unwired and collection disabled until a design protects the generation across abrupt host termination and the lifetime of any process that can still access it.

## Implementation contract — worker-owned generation leases (proposed)

The shared runtimepin.Lock is only a coordination primitive. It is not yet a consumer-lifetime guarantee. The next implementation must separate the host's control-plane lifetime from the artifact consumer's lifetime.

### Lease ownership

- The process that executes code from an installed generation must own a shared pin for that exact (type, version, digest) before it can read or execute the artifact.
- The pin must be acquired while the store's version lock is held, after resolving the authoritative active digest and before releasing that version lock. This closes the activation/collection race.
- The worker releases the pin only after it has stopped using the generation. A host-side bookkeeping object must not be the sole owner if the worker can outlive the host.
- If a worker can create a descendant that continues to access the generation after the worker exits, the descendant must either own a duplicated pin or be guaranteed to terminate before the worker releases its pin. An inherited descriptor is not sufficient evidence unless the complete spawn chain is controlled and tested.
- A worker launch must fail closed if the pin cannot be transferred or its identity cannot be verified. There is no fallback to an unpinned launch when collection may be enabled.

### Unix transport constraints

flock locks are associated with the open file description. A duplicated/inherited descriptor can keep a shared lock alive after the original process exits, but the current O_CLOEXEC open intentionally prevents accidental inheritance.

A future Unix launch API may explicitly duplicate the pin descriptor into a worker using exec.Cmd.ExtraFiles. It must not mutate the original descriptor's close-on-exec flag globally. The worker protocol must identify the descriptor, validate the expected generation identity, and close it deterministically. Any child that can outlive the worker must receive its own duplicate through the controlled spawn API. Arbitrary descendants, daemonization, descriptor closing, and process-group escape remain adversarial cases; if they cannot be controlled, the platform's collector stays disabled.

Do not treat PR_SET_PDEATHSIG as process-tree containment: it applies to the direct child and has a parent-death race unless the child validates its parent identity after setup. Do not treat process groups as parent-death containment.

### Windows transport constraints

A Windows implementation must not start executing a runtime before containment is established. Assigning a process to a Job Object after exec.Cmd.Start is racy because the child may execute or create descendants before assignment.

The implementation must use a suspended process creation path (or an equivalent atomic launch primitive), assign the process to a Job Object configured with JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, then resume the primary thread. The Job Object handle must be owned so that abrupt host termination closes the final handle and the kernel terminates all associated processes. Nested-job restrictions, breakaway flags, handle inheritance, and failure cleanup must be explicitly handled and tested on supported Windows versions.

If worker-owned pin transfer is used instead of, or in addition to, Job Objects, use explicit handle inheritance with a documented ownership contract. Do not assume Go's Unix ExtraFiles behavior exists on Windows.

### Platform gate

The initial implementation must ship behind a platform capability gate. A platform is GC-eligible only after CI demonstrates:
- the worker owns a pin before artifact access;
- host crash does not release the last pin while any process can still access the generation;
- descendants cannot escape both containment and pin ownership;
- exclusive collection remains blocked until the final consumer exits;
- all failure paths close handles and do not strand suspended processes.

Linux, macOS/BSD, and Windows are separate acceptance targets. A passing Linux test does not authorize collection on Windows or other Unix platforms. Until a platform passes its own adversarial suite, retain its inactive generations indefinitely.


## Implementation note: explicit Unix pin-handle handoff

The shared runtimepin primitive now exposes an explicit Unix-only
`DetachForTransfer` operation on both `Lock` and `GenerationLease`. It
duplicates the locked file descriptor with close-on-exec semantics, then
closes the host copy without issuing `LOCK_UN`. The caller can place the
duplicate in `exec.Cmd.ExtraFiles`; after a successful start it must close
the parent duplicate, leaving the child descriptor as the lock owner. If
start fails, the caller must close the duplicate to release the pin.

This primitive is deliberately not wired into the process worker pool yet.
The worker startup protocol still needs to validate the transferred
(type, version, digest) identity before artifact access, define ownership for
pooled workers and all descendants, and prove that workers cannot silently
close or discard the descriptor. Windows transfer remains unsupported until
suspended process creation and Job Object assignment are implemented. GC
therefore remains disabled.


## Implementation note: generation identity at the provider boundary

The provider specification now carries the frozen artifact digest in addition to
type and version. The process provider includes all three values in its worker
pool key and sends the digest in the worker Initialize metadata. This prevents
a replacement artifact published under the same logical version from reusing a
worker process that was launched from a different immutable generation.

The pool-isolation regression test covers two different digests with the same
type and version. This closes a generation-identity collision in worker reuse;
it does not by itself establish crash-safe worker pin ownership or descendant
containment, so the GC gate remains unchanged.


## Implementation note: per-Start pool ownership and shutdown ordering

The process provider now returns a distinct instance handle for each successful
Provider.Start, while those handles may share one immutable-generation worker
pool. Each handle makes Close idempotent for its own holder reference and
rejects subsequent Execute and Health calls. This prevents one caller's
repeated close from decrementing another caller's ownership reference.

The final holder marks the pool closed while holding the pool mutex, before
running the provider-index deregistration callback. Provider.Start attempts
to acquire an existing pool only if it is still open; when it observes a
closing pool, it replaces that stale index entry. The old shutdown callback
uses pointer identity, so it cannot remove a newer pool installed during the
callback window.

Pool capacity reservations now also track in-flight starts. Shutdown closes
admission under the same mutex and waits for those reservations to either
become registered workers or clean up their failed launch before teardown
returns. The wait-group Add operation is serialized against shutdown's closed
transition, preventing Add/Wait misuse. Deterministic tests cover repeated
instance close, the close/index-removal race, and shutdown waiting for a
reserved launch.

These changes make pool ownership and graceful shutdown more precise, but they
do not transfer generation pins to workers or descendants and do not prove
containment after abrupt host termination. Generation GC remains disabled.


## Implementation note: closing worker admission and waking waiters

The process worker pool now owns a close-notification channel. The transition
to closed state closes this channel while holding the pool mutex, including
both final-holder release and provider-forced shutdown. Requests waiting for
worker capacity select on this notification and return a closed-pool error
instead of remaining blocked until their execution deadline.

Idle worker checkout and return are also ordered against shutdown under the
pool mutex. The fast-path checkout checks pool state and drains the available
channel within the same critical section; the capacity-wait path rechecks state
after receiving a worker. Worker returns publish to the channel while holding
the same mutex. This prevents new worker leases from being admitted after the
pool has closed.

Regression tests verify that shutdown rejects an idle worker still present in
the availability channel and promptly wakes a request blocked at pool
capacity. This remains a graceful pool-lifecycle guarantee, not proof of
abrupt-host-crash containment or descendant pin ownership. Generation GC
remains disabled.


## Implementation note: terminal provider shutdown

The process provider now has an explicit terminal closed state. Provider.Close
sets this state under the provider mutex before detaching the shared-pool index;
both the canonical gRPC and legacy JSON Start paths reject new instances after
that transition. The gRPC path rechecks while holding the same mutex used to
insert or acquire pools, so a Start racing Close either inserts before shutdown
and is included in its pool snapshot, or observes closed and fails.

Provider.Close is also joinable and idempotent. The first caller performs
shutdown and publishes one completion channel and result; concurrent and later
callers wait for that same shutdown rather than returning while the first
caller is still terminating pools. A joining caller may abandon its wait
through its own context deadline without interrupting the first shutdown.

Tests cover both protocol families, rejection of Start while shutdown is
blocked in a pool callback, and concurrent Close callers waiting for common
completion. This prevents new pools from escaping a provider-wide shutdown but
does not change worker-owned pin transfer or abrupt-host-crash requirements.
Generation GC remains disabled.


A regression assertion also verifies that a concurrent Close caller whose
context is already cancelled receives that context error without cancelling or
prematurely completing the first caller's shutdown.


## Implementation note: cancellable worker startup lifetime

Each gRPC worker pool now owns a lifetime context. A child worker process is
created from that context, rather than a detached copy of the request context.
The startup readiness/initialization context still observes the initiating
request deadline, but is also cancelled when the pool closes. Shutdown cancels
the pool lifetime before waiting for reserved worker starts, so processes that
have not yet completed readiness or initialization are terminated and their
reservations can settle immediately instead of waiting up to the full startup
timeout.

Failed startup paths explicitly cancel the child process before reaping it.
A delayed-readiness fixture and regression test exercise a child that starts
but never publishes its ready file; pool shutdown must cancel that process and
complete its startup wait promptly. This improves graceful shutdown and does
not establish containment after abrupt host termination or descendant pin
ownership. Generation GC remains disabled.


A second regression distinguishes request cancellation from pool shutdown.
When the request that initiated a delayed worker startup is cancelled, the
child is reaped and the reserved slot is released, but the shared pool remains
open. This is required when other holders share the same pool: one caller's
deadline must not close resources owned by the remaining holders.


## Implementation note: independent worker pin fork

The original DetachForTransfer operation duplicates the current file descriptor.
On Unix, dup shares the same open file description and therefore the same flock
ownership: issuing LOCK_UN from the host copy can release the lock for every
duplicate. That operation remains appropriate only when ownership is fully
transferred and the host no longer needs the original lock.

Added Lock.ForkShared and the GenerationLease.ForkForTransfer convenience API.
They open the same persistent lock path again and acquire a new shared flock,
creating an independent open file description. The new descriptor can then be
detached and passed through ExtraFiles while the host keeps its original lease.
Closing the host lease cannot unlock the worker's independent lock. The Unix
subprocess regression explicitly closes the host lease, proves an exclusive
collector remains blocked while the child descriptor is live, kills the child,
and then proves exclusive acquisition succeeds.

This is a transport foundation only. It is not wired into the process provider,
does not validate worker identity or enforce descriptor retention, and does not
cover descendants. Windows still returns ErrTransferUnsupported. Generation
GC remains disabled until worker and descendant containment is proven on each
supported platform.


Two additional tests cover the independent fork lifecycle: closing the host
lease must leave the forked shared lock active on all platforms, and closing
the detached fork descriptor after a failed child start must release that
independent lock. Windows still cannot transfer the handle; it exercises the
in-process shared-fork behavior only.


## Lease-level independent fork API

The independent shared-pin fork is now exposed on GenerationLease as
ForkShared(ctx), returning a second lease with the same RootDir and a separately
acquired OS lock. ForkForTransfer(ctx) is implemented in terms of that lease
fork and detaches only the fork; the original GenerationLease remains owned by
the caller. If descriptor detachment fails, the temporary fork is explicitly
closed. Cross-platform tests prove closing the original lease does not permit
exclusive collection while the fork is held, and that a closed source lease
cannot be forked.

This API is a pool/worker ownership foundation. It is not wired into process
startup yet, and descendant retention/containment is still unresolved. GC
remains disabled.

## Implementation note: shared worker-pool pin ownership

The provider specification now accepts an optional generation-pin acquisition
callback. The Xiron Engine plugin supplies it by independently forking the exact
frozen generation lease already acquired for the adapter. The process provider
invokes the callback only when it creates a new gRPC worker pool; additional
instances sharing that pool do not create redundant pins.

The worker pool owns this pin independently of its per-Start instance handles.
It releases the pin only after final-holder/provider shutdown has closed every
registered worker. If worker teardown or pin release reports an error, the
pin is retained in a process-lifetime quarantine so file finalization cannot
silently release it while worker termination remains uncertain.

This closes the graceful shared-pool ownership gap: closing one adapter cannot
be the event that releases the pool's generation protection while other pool
holders and workers remain alive. It does not transfer the pin into worker
processes and does not protect against abrupt Xiron Engine termination. Descendant
ownership, crash-safe containment, and Windows Job Object launch remain open;
generation GC remains disabled.


## Implementation note: Unix worker-process pin inheritance

The process provider now recognizes the pool-owned generation lease's
ForkForTransfer operation. Before starting a worker on supported Unix systems,
it acquires an independent shared pin, attaches its descriptor through
exec.Cmd.ExtraFiles, and supplies the descriptor index plus type, version, and
digest identity in the worker environment. The parent closes its transferred
descriptor immediately after a successful Start; on every pre-start or Start
failure path it closes the descriptor itself. The original pool lease remains
independent and continues protecting the generation during ordinary host
operation.

The gRPC test runtime validates the descriptor and generation identity during
process initialization and retains the descriptor for its process lifetime.
The integration test removes both host-side pin references while the worker
remains live, proves exclusive acquisition is still blocked, then closes the
worker and proves the exclusive lock becomes available.

This establishes a concrete worker-process ownership path for Unix. It does
not make arbitrary descendants inherit the descriptor: child processes may
close or omit inherited descriptors, daemonize, or escape the worker process
group. The test fixture proves the direct worker only. Windows remains on the
host-owned lease path until suspended creation and Job Object assignment are
implemented. Generation GC remains disabled on all platforms.

A further failure-path test removes the executable after provider instance
creation but before worker startup. The attempted launch fails after the
independent pin descriptor is prepared; the test then closes host/pool leases
and proves an exclusive pin can be acquired. The worker environment now also
exports the frozen digest through capabilityruntime.EnvDigest so the worker
can compare all three identity components to the inherited pin metadata.

## Go executor SDK worker-pin validation

The Go executor SDK now treats an inherited generation-pin descriptor as part
of gRPC worker startup. When the process provider supplies the descriptor
environment value, Serve wraps and validates the descriptor, verifies that its
type, version, and digest identity match the runtime's frozen environment, and
retains a strong process-scoped file reference until the worker exits. Invalid,
missing, or mismatched identity metadata fails startup rather than silently
running with an unverified pin. The descriptor environment names are shared
executor constants and the process provider uses those constants.

This makes the direct-worker ownership path automatic for Go SDK runtimes. It
does not pass the pin to subprocesses launched by the handler and does not
prove descendant lifetime. Other runtime implementations must preserve the
inherited descriptor themselves. Generation GC remains disabled.

A further Unix SDK regression uses a real shared runtimepin lock rather than a
regular test file. It forks/detaches a shared lock descriptor, passes a
duplicate through the SDK retention path, closes the original host lock and
transfer wrapper, and confirms exclusive acquisition remains blocked. Releasing
the SDK's retained descriptor then allows exclusive acquisition. This verifies
the kernel lock's lifetime under the SDK owner. It remains a direct-worker
guarantee and does not cover descendants or make GC eligible.


## Implementation note — verified archive object cache (2026-12-26)

The application artifact layer now includes a file CAS for downloaded package payloads:

- Objects are keyed by the canonical SHA-256 of the downloaded file bytes, independently of Executor or provider name/version.
- Publication uses a per-digest persistent cross-process exclusive lock, a same-filesystem staging file, a content re-check, and atomic rename.
- Cache lookup re-hashes the object. Corrupt or unsafe object entries are quarantined and are never returned as hits.
- Executor and provider installers consult the cache before downloading when the source supplies an expected SHA-256. A verified hit avoids a second download; Executor staging links the cached bytes into its transport staging path.
- The archive object digest remains distinct from the installed Executor/provider tree digest and from any Module archive/manifest/schema digest.

This is an archive-byte cache scoped to each installer store root, not yet the machine-wide shared Module/Executor CAS/catalog described in this ADR. It does not provide Module package storage, global reference metadata, inventory, or garbage collection. No destructive GC is enabled. Executor generation GC remains gated on the process-containment evidence above; this archive cache currently retains objects indefinitely.
