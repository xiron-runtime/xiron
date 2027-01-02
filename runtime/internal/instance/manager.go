package instance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/assembly"
	"github.com/xiron-runtime/xiron/runtime/internal/event"
	"github.com/xiron-runtime/xiron/runtime/internal/execution"
	"github.com/xiron-runtime/xiron/runtime/internal/planner"
	"github.com/xiron-runtime/xiron/runtime/internal/plugin"
	"github.com/xiron-runtime/xiron/runtime/internal/resolver"
	"github.com/xiron-runtime/xiron/runtime/internal/runtimeconfig"
	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	"github.com/xiron-runtime/xiron/shared/types/builtins"
	core "github.com/xiron-runtime/xiron/shared/types/core"
	"github.com/xiron-runtime/xiron/shared/types/protocol"
)

type Manager struct {
	mu sync.RWMutex

	instancesByKey map[protocol.InstanceKey]*Instance
	instancesByID  map[string]*Instance

	parent     context.Context
	workers    int
	store      storage.Store
	metadata   *metadataStore
	assemblies *assembly.Repository

	// blueprintCompiler recompiles the frozen assembly artifact for result
	// reads. Execution snapshots deliberately omit the blueprint, so the
	// result contract has to be rebuilt from the immutable artifact the
	// execution recorded when it started.
	blueprintCompiler *planner.Compiler
	// blueprintMu serializes compilation: planner.Compiler holds transient
	// state for the duration of Compile and is not safe for concurrent use.
	blueprintMu sync.Mutex

	// detachedDrainTimeout is the budget each instance gives detached work to
	// finish after the instance stops. A non-positive value selects the engine
	// default.
	detachedDrainTimeout time.Duration

	// builtinPolicy bounds the built-in executors every instance
	// this manager creates registers.
	builtinPolicy builtins.Policy

	// durability is the execution durability mode ("none", "history", or
	// "durable"). It decides whether interrupted executions are failed on
	// restart or left for recovery to resume.
	durability string

	// executionPolicy is the resolved deployment policy every instance created
	// by this manager applies to waits, timers, and execution lifetime.
	executionPolicy runtimeconfig.ExecutionPolicy

	// ownerRole is the desired owner role for this manager. Used to determine
	// lease preference when acquiring the execution owner lease.
	ownerRole storage.OwnerRole

	// onOwnerChanged publishes lease ownership transitions.
	onOwnerChanged func(bool)

	// ownerLease is the current execution owner lease for this store. It is
	// acquired at manager startup and checked before every durable mutation.
	ownerLeaseMu sync.RWMutex
	ownerLease   *storage.OwnerLeaseModel
	ownerID      string
	leaseCancel  context.CancelFunc
	leaseDone    chan struct{}
	closeMu      sync.Mutex
	mutationGate chan struct{}

	// lifecycle is guarded by mu. Once closing begins, no new instance may be
	// admitted; a failed Close remains retryable but keeps admission fenced.
	closing bool
	closed  bool
}

// acquireMutation serializes manager-level destructive operations with Close.
// The channel makes waiting context-aware; callers cannot begin a mutation once
// shutdown has published its admission fence.
func (m *Manager) acquireMutation(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.mutationGate:
	}
	// A ready gate and a cancelled context may both be selectable. Recheck
	// after acquisition so cancellation never starts a destructive operation.
	if err := ctx.Err(); err != nil {
		m.mutationGate <- struct{}{}
		return nil, err
	}
	m.mu.RLock()
	closing := m.closing || m.closed
	m.mu.RUnlock()
	if closing {
		m.mutationGate <- struct{}{}
		return nil, ErrManagerClosed
	}
	return func() { m.mutationGate <- struct{}{} }, nil
}

// ErrActiveExecutions reports a destructive operation refused because an
// instance still owns executions that have not reached a terminal state.
var ErrActiveExecutions = errors.New("instance has unfinished executions")

// ErrManagerClosed reports that instance creation was attempted after manager
// shutdown began. A failed shutdown remains closed to admission until retried.
var ErrManagerClosed = errors.New("instance manager is closing or closed")

func NewManager(parent context.Context, workers int, detachedDrainTimeout time.Duration, store storage.Store, assemblies *assembly.Repository, opts ...Option) (*Manager, error) {
	if parent == nil {
		parent = context.Background()
	}
	if workers <= 0 {
		workers = 8
	}
	var optsApplied options
	for _, opt := range opts {
		if opt != nil {
			opt(&optsApplied)
		}
	}
	durability, err := NormalizeDurability(optsApplied.Durability)
	if err != nil {
		return nil, err
	}
	executionPolicy := optsApplied.executionPolicy
	if !optsApplied.executionPolicySet {
		// Resolve the same canonical defaults instance.New would use, so every
		// instance receives a fully populated policy rather than a zero value.
		executionPolicy, err = runtimeconfig.ResolveExecutionPolicy(runtimeconfig.ExecutionPolicyInput{})
		if err != nil {
			return nil, fmt.Errorf("resolve default execution policy: %w", err)
		}
	}
	// Result reads rebuild the frozen blueprint from the registered artifact;
	// compile once per manager rather than once per read. The compiler is
	// owned here so instance reads never depend on a live instance runtime.
	celCompiler, err := resolver.NewCELCompiler(resolver.DefaultCELConfig())
	if err != nil {
		return nil, fmt.Errorf("create cel compiler: %w", err)
	}
	blueprintCompiler, err := planner.NewCompiler(celCompiler)
	if err != nil {
		return nil, fmt.Errorf("create blueprint compiler: %w", err)
	}

	// Determine the owner role from options, defaulting to Project.
	role := storage.OwnerRoleProject
	if optsApplied.ownerRole != "" {
		role = optsApplied.ownerRole
	}

	m := &Manager{
		instancesByKey:       make(map[protocol.InstanceKey]*Instance),
		instancesByID:        make(map[string]*Instance),
		parent:               parent,
		workers:              workers,
		store:                store,
		metadata:             newMetadataStore(store),
		assemblies:           assemblies,
		blueprintCompiler:    blueprintCompiler,
		detachedDrainTimeout: detachedDrainTimeout,
		builtinPolicy:        optsApplied.builtinPolicy,
		durability:           durability,
		executionPolicy:      executionPolicy,
		ownerRole:            role,
		mutationGate:         make(chan struct{}, 1),
	}

	m.mutationGate <- struct{}{}
	m.onOwnerChanged = optsApplied.onOwnerChanged

	// Acquire the execution owner lease BEFORE recovering executions so that
	// recovery and dispatch are fenced to the lease holder. The project
	// runtime has preference over the daemon; if another process already owns
	// the lease, the new manager records a conflict so mutable operations are
	// rejected and recovery is deferred to the existing owner.
	ownerID := string(core.NewID("manager_"))
	lease, err := m.store.AcquireOwnerLease(m.parent, ownerID, role)
	if err != nil {
		// If we cannot acquire the lease (e.g., daemon holds it and project
		// cannot preempt because daemon lease is still live), we still allow
		// the manager to start but mark it as a non-owner so that mutable
		// operations are rejected.
		slog.Warn("could not acquire execution owner lease", slog.String("error", err.Error()))
		lease = &storage.OwnerLeaseModel{
			OwnerID: ownerID,
			Role:    role,
		}
	}
	m.ownerID = ownerID
	m.setOwnerLease(lease)

	// Keep the store-scoped lease alive for the lifetime of the manager. The
	// heartbeat starts before recovery because rebuilding a large durable
	// instance can take longer than the lease TTL.
	if lease != nil && lease.OwnerID == ownerID && lease.Revision != 0 {
		m.startOwnerLeaseHeartbeat()
	}

	if err := m.reconcile(parent); err != nil {
		cleanupErr := m.cleanupFailedStartup()
		return nil, errors.Join(err, cleanupErr)
	}

	return m, nil
}

// cleanupFailedStartup drains any runtimes that recovery started before a
// later recovery step failed. NewManager does not return the Manager on this
// path, so leaving those instances running would orphan schedulers and workers
// with no owner able to stop them. Stop runtimes before releasing the lease.
// sortInstancesByID gives manager-wide lifecycle operations a stable order.
// This makes cleanup failures reproducible and keeps bulk operations predictable.
func sortInstancesByID(instances []*Instance) {
	sort.Slice(instances, func(i, j int) bool {
		return instances[i].ID < instances[j].ID
	})
}

func (m *Manager) cleanupFailedStartup() error {
	m.mu.RLock()
	instances := make([]*Instance, 0, len(m.instancesByID))
	for _, inst := range m.instancesByID {
		instances = append(instances, inst)
	}
	m.mu.RUnlock()
	sortInstancesByID(instances)

	var cleanupErrors []error
	unsafeToReleaseLease := false
	for _, inst := range instances {
		status := inst.Status()
		if status != StatusRunning && status != StatusStarting && status != StatusStopping {
			continue
		}
		if err := inst.Stop(); err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("stop recovered instance %s after startup failure: %w", inst.ID, err))
		}
		// Stop may fail before the runtime reaches a terminal state (for
		// example, a read-only instance cannot perform a fenced shutdown).
		// Releasing the manager lease in that case would let a successor run
		// while this process could still have live workers. Keep the lease until
		// its TTL expires; the store fence remains the safety boundary.
		status = inst.Status()
		if status == StatusRunning || status == StatusStarting || status == StatusStopping {
			unsafeToReleaseLease = true
			cleanupErrors = append(cleanupErrors, fmt.Errorf(
				"recovered instance %s remains %s after startup cleanup; retaining execution owner lease",
				inst.ID, status,
			))
		}
	}

	if m.leaseCancel != nil {
		m.leaseCancel()
	}
	if m.leaseDone != nil {
		<-m.leaseDone
	}
	if unsafeToReleaseLease {
		// NewManager does not return this Manager on startup failure, so there
		// is no owner available to retry cleanup or stop a restarted heartbeat.
		// Retain the current lease until its TTL expires; store fencing remains
		// the safety boundary for any orphaned runtime work.
		return errors.Join(cleanupErrors...)
	}
	lease := m.ownerLeaseSnapshot()
	if lease == nil || lease.OwnerID != m.ownerID || lease.Revision == 0 {
		return errors.Join(cleanupErrors...)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := storage.ReleaseOwnerLease(m.store, ctx, m.ownerID, lease.Revision); err != nil && !errors.Is(err, storage.ErrOwnerConflict) {
		cleanupErrors = append(cleanupErrors, fmt.Errorf("release execution owner lease after startup failure: %w", err))
	} else {
		m.invalidateOwnerLeaseIfCurrent(lease)
	}
	return errors.Join(cleanupErrors...)
}

// reconcile registers instances whose metadata was persisted by a previous
// process so their executions and events remain queryable after a restart.
// Instances are restored as metadata-only records and are not started.
func (m *Manager) reconcile(ctx context.Context) error {
	// Establish ownership before restore: history-mode restore can terminalize
	// interrupted executions, so it must never run on a read-only frontend.
	ownerErr := m.enforceOwner()
	isOwner := ownerErr == nil
	if ownerErr != nil && !errors.Is(ownerErr, storage.ErrOwnerConflict) {
		return fmt.Errorf("verify execution owner before restore: %w", ownerErr)
	}
	ownerID, ownerRevision := "", uint64(0)
	if isOwner {
		var err error
		ownerID, ownerRevision, err = m.ownerFence()
		if err != nil {
			return fmt.Errorf("capture execution owner fence: %w", err)
		}
	}

	records, err := m.metadata.List(ctx)
	if err != nil {
		return fmt.Errorf("load instance metadata: %w", err)
	}
	// Non-owners must not sweep or rewrite execution state. Durable owners leave
	// interrupted work for recovery; history/none owners fail it under the lease.
	preserveUnfinished := m.durability == DurabilityDurable || !isOwner
	for _, rec := range records {
		i, err := restoreInstance(
			m.parent,
			rec,
			execution.NewExecutionStore(m.store),
			event.NewStore(m.store),
			preserveUnfinished,
			!isOwner,
			ownerID,
			ownerRevision,
		)
		if err != nil {
			if errors.Is(err, storage.ErrOwnerConflict) {
				// History-mode restore can write terminal execution transitions.
				// Its transaction fence is authoritative; propagate the loss to
				// every runtime rather than returning with the lease cached.
				m.invalidateOwnerLeaseIfCurrent(&storage.OwnerLeaseModel{OwnerID: ownerID, Revision: ownerRevision})
			}
			return fmt.Errorf("restore instance %s: %w", rec.ID, err)
		}
		m.instancesByID[rec.ID] = i
		m.instancesByKey[i.Key] = i
	}
	if !isOwner {
		slog.Info("manager is not the execution owner; restored instances remain read-only")
		return nil
	}

	// Phase 4: only the current store owner may recover unfinished executions.
	if err := m.recoverExecutions(ctx); err != nil {
		return fmt.Errorf("recover executions: %w", err)
	}
	return nil
}

func (m *Manager) recoverExecutions(ctx context.Context) error {
	// Enforce owner lease: only the lease owner may recover executions.
	if err := m.enforceOwner(); err != nil {
		return fmt.Errorf("recover executions: %w", err)
	}
	ownerID, ownerRevision, err := m.ownerFence()
	if err != nil {
		return fmt.Errorf("capture recovery owner fence: %w", err)
	}
	// Recovery is meaningful only in durable mode. In "none" and "history"
	// modes restoreInstance has already failed every unfinished execution, so
	// there is nothing to resume and recovery is deliberately a no-op.
	if m.durability != DurabilityDurable {
		return nil
	}

	execStore := execution.NewExecutionStore(m.store)
	all, err := execStore.List(ctx)
	if err != nil {
		return fmt.Errorf("list executions for recovery: %w", err)
	}

	byID := make(map[core.ID]*execution.Execution, len(all))
	groups := make(map[core.ID][]*execution.Execution)
	for _, exec := range all {
		byID[exec.ID] = exec
		if exec.IsTerminal() {
			continue
		}
		// An execution without assembly identity and without a parent predates
		// durable execution. Its mode never promised resumption, so it is left
		// to the non-durable sweep rather than guessed at here.
		if exec.AssemblyID == "" && exec.ParentExecutionID == "" {
			continue
		}
		groups[exec.InstanceID] = append(groups[exec.InstanceID], exec)
	}

	// Map iteration would otherwise make recovery order depend on runtime
	// hash seeding. Stable ordering makes partial recovery and its cleanup
	// reproducible across restarts and test runs.
	instanceIDs := make([]string, 0, len(groups))
	for instanceID := range groups {
		instanceIDs = append(instanceIDs, string(instanceID))
	}
	sort.Strings(instanceIDs)
	for _, rawInstanceID := range instanceIDs {
		instanceID := core.ID(rawInstanceID)
		executions := groups[instanceID]
		sort.Slice(executions, func(i, j int) bool {
			return string(executions[i].ID) < string(executions[j].ID)
		})
		rec, err := m.metadata.Get(ctx, string(instanceID))
		if errors.Is(err, storage.ErrNotFound) {
			// The execution carries the immutable artifact reference itself, so
			// missing instance metadata is not a reason to abandon work that can
			// still be resumed. Recovery recreates the metadata after the
			// instance starts.
			rec = metadata{ID: string(instanceID)}
		} else if err != nil {
			return fmt.Errorf("recover instance %s: load metadata: %w", instanceID, err)
		}

		key := recoveryKey(rec, executions)
		if key.AssemblyID == "" || key.Version == "" {
			// Legacy durable records without an immutable identity cannot be
			// resumed safely. The non-durable sweep already owns their fate.
			continue
		}
		reg, err := m.assemblies.Resolve(ctx, key)
		if err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				if failErr := m.failUnrecoverable(ctx, execStore, executions, key, err); failErr != nil {
					return failErr
				}
				continue
			}
			return fmt.Errorf("recover instance %s against %s: %w", instanceID, key.String(), err)
		}
		if err := m.recoverInstance(ctx, rec, reg, executions, byID, execStore); err != nil {
			if errors.Is(err, storage.ErrOwnerConflict) {
				// Adoption and scheduler recovery are fenced operations. A
				// conflict invalidates the manager epoch, not just this instance.
				m.invalidateOwnerLeaseIfCurrent(&storage.OwnerLeaseModel{OwnerID: ownerID, Revision: ownerRevision})
			}
			return err
		}
	}
	return nil
}

// recoveryKey prefers the instance's recorded artifact reference, falling back to
// the identity carried by a durable execution. The hash and environment are
// carried through so recovery resolves the exact artifact the execution started
// with, never the newest artifact for the version.
func recoveryKey(rec metadata, executions []*execution.Execution) protocol.InstanceKey {
	key := protocol.InstanceKey{
		AssemblyID: rec.AssemblyID,
		Version:    rec.Version,
		Hash:       rec.Hash,
		Env:        rec.Env,
	}
	if key.AssemblyID != "" && key.Version != "" {
		return key
	}
	for _, exec := range executions {
		if exec.AssemblyID == "" {
			continue
		}
		return protocol.InstanceKey{
			AssemblyID: exec.AssemblyID,
			Version:    exec.Version,
			Hash:       exec.Hash,
			Env:        exec.Env,
		}
	}
	return key
}

// failUnrecoverable records an explicit failure for executions whose immutable
// artifact is gone. Leaving them running would report work that no process can
// advance; silently dropping them would hide the loss. The failure names the
// artifact so an operator can decide whether retention or the execution is at
// fault.
func (m *Manager) failUnrecoverable(ctx context.Context, store *execution.ExecutionStore, executions []*execution.Execution, key protocol.InstanceKey, cause error) error {
	var failures []error
	for _, exec := range executions {
		reason := fmt.Errorf("recover execution %s: immutable assembly artifact %s is unavailable: %w", exec.ID, key.String(), cause)
		if !exec.MarkFailed(reason) {
			continue
		}
		ownerID, revision, ownerErr := m.ownerFence()
		if ownerErr != nil {
			failures = append(failures, fmt.Errorf("fence unrecoverable execution %s: %w", exec.ID, ownerErr))
			continue
		}
		if err := store.SaveTransition(ctx, exec, nil, ownerID, revision); err != nil {
			if errors.Is(err, storage.ErrOwnerConflict) {
				// The transaction fence is authoritative even if the cached
				// lease still appears valid. Stop all live runtimes immediately.
				m.invalidateOwnerLeaseIfCurrent(&storage.OwnerLeaseModel{OwnerID: ownerID, Revision: revision})
			}
			failures = append(failures, fmt.Errorf("persist unrecoverable execution %s: %w", exec.ID, err))
		}
	}
	return errors.Join(failures...)
}

// setOwnerLease replaces the cached lease under the lease mutex.
func (m *Manager) setOwnerLease(lease *storage.OwnerLeaseModel) {
	m.ownerLeaseMu.Lock()
	// A non-empty cached lease represents an ownership epoch this manager
	// previously held. Its owner ID may already have been replaced locally,
	// which is precisely one of the conditions setOwnerLease must publish.
	wasOwner := m.ownerLease != nil && m.ownerLease.Revision != 0
	if lease == nil {
		m.ownerLease = nil
	} else {
		copy := *lease
		m.ownerLease = &copy
	}
	isOwner := m.ownerLease != nil &&
		m.ownerLease.OwnerID == m.ownerID &&
		m.ownerLease.Revision != 0 &&
		!storage.LeaseExpired(m.ownerLease)
	m.ownerLeaseMu.Unlock()

	if wasOwner && !isOwner {
		// Stop live runtimes as soon as the manager learns that its fencing
		// epoch is no longer authoritative. Store-side fencing remains the
		// final guard, but leaving schedulers alive would waste work and allow
		// them to continue accepting in-memory activity until the next write.
		go m.failInstancesOnOwnershipLoss()
	}
	if wasOwner != isOwner && m.onOwnerChanged != nil {
		m.onOwnerChanged(isOwner)
	}
}

// failInstancesOnOwnershipLoss snapshots the manager's instances before
// initiating failure. Instance cleanup invokes manager callbacks, so no manager
// lock may be held while fail starts its shutdown path.
func (m *Manager) failInstancesOnOwnershipLoss() {
	m.mu.RLock()
	instances := make([]*Instance, 0, len(m.instancesByID))
	for _, inst := range m.instancesByID {
		instances = append(instances, inst)
	}
	m.mu.RUnlock()
	sortInstancesByID(instances)

	for _, inst := range instances {
		inst.fail(storage.ErrOwnerConflict)
	}
}

// IsExecutionOwner reports whether this manager currently holds the execution
// owner lease, checking the authoritative store rather than only cached state.
func (m *Manager) IsExecutionOwner() bool {
	return m.enforceOwner() == nil
}

// ownerLeaseSnapshot returns a detached copy so callers never race a heartbeat
// updating the expiry timestamp.
func (m *Manager) ownerLeaseSnapshot() *storage.OwnerLeaseModel {
	m.ownerLeaseMu.RLock()
	defer m.ownerLeaseMu.RUnlock()
	if m.ownerLease == nil {
		return nil
	}
	copy := *m.ownerLease
	return &copy
}

// renewOwnerLeaseLoop renews the store-scoped lease without changing its
// fencing epoch. Ownership conflicts are terminal for this manager: it becomes
// read-only and must not try to steal ownership back from another process.
// Close stops the lease heartbeat and releases this manager's current
// store-scoped owner lease. The fencing revision is checked by storage, so a
// stale manager can never release a lease that has already been transferred.
// Callers should stop live instances before closing the manager.
func (m *Manager) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	// Serialize concurrent callers, but do not memoize failures: callers may
	// retry after a transient runtime shutdown or lease-store failure.
	if err := ctx.Err(); err != nil {
		return err
	}
	m.closeMu.Lock()
	defer m.closeMu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-m.mutationGate:
	}
	defer func() { m.mutationGate <- struct{}{} }()
	// As with ordinary mutations, prefer cancellation when it raced with an
	// immediately available gate; do not publish the shutdown admission fence.
	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	// Publish the admission fence under the same lock used by GetOrCreate.
	// Any creator already holding the lock finishes before this snapshot;
	// creators arriving later observe closing and cannot publish a runtime.
	m.closing = true
	instances := make([]*Instance, 0, len(m.instancesByID))
	for _, inst := range m.instancesByID {
		instances = append(instances, inst)
	}
	m.mu.Unlock()
	sortInstancesByID(instances)

	var closeErrors []error
	unsafeToReleaseLease := false
	for _, inst := range instances {
		if err := ctx.Err(); err != nil {
			return errors.Join(errors.Join(closeErrors...), err)
		}
		status := inst.Status()
		if status != StatusRunning && status != StatusStarting && status != StatusStopping {
			continue
		}
		if err := inst.Stop(); err != nil {
			closeErrors = append(closeErrors, fmt.Errorf("stop instance %s during manager close: %w", inst.ID, err))
		}
		status = inst.Status()
		if status == StatusRunning || status == StatusStarting || status == StatusStopping {
			unsafeToReleaseLease = true
			closeErrors = append(closeErrors, fmt.Errorf(
				"instance %s remains %s during manager close; retaining execution owner lease",
				inst.ID, status,
			))
		}
	}
	if unsafeToReleaseLease {
		return errors.Join(closeErrors...)
	}

	// Stop heartbeats only after runtimes are drained. A failed drain leaves
	// the heartbeat active, preserving ownership while the caller repairs the
	// runtime and retries Close.
	if m.leaseCancel != nil {
		m.leaseCancel()
	}
	if m.leaseDone != nil {
		done := m.leaseDone
		select {
		case <-done:
		case <-ctx.Done():
			// The cancelled heartbeat must be allowed to exit before a
			// replacement starts. Defer the restart so Close can return
			// promptly without leaving the retained lease unrenewed.
			go func() {
				<-done
				m.closeMu.Lock()
				defer m.closeMu.Unlock()
				m.mu.RLock()
				closed := m.closed
				m.mu.RUnlock()
				if !closed {
					m.startOwnerLeaseHeartbeat()
				}
			}()
			return errors.Join(errors.Join(closeErrors...), ctx.Err())
		}
	}
	if err := ctx.Err(); err != nil {
		// The old heartbeat has exited, so it is safe to start a new generation
		// and keep the retained lease alive for a later Close retry.
		m.startOwnerLeaseHeartbeat()
		return errors.Join(errors.Join(closeErrors...), err)
	}

	lease := m.ownerLeaseSnapshot()
	if lease == nil || lease.OwnerID != m.ownerID || lease.Revision == 0 {
		m.mu.Lock()
		m.closed = true
		m.mu.Unlock()
		return errors.Join(closeErrors...)
	}
	releaseErr := storage.ReleaseOwnerLease(m.store, ctx, m.ownerID, lease.Revision)
	if errors.Is(releaseErr, storage.ErrOwnerConflict) {
		// Ownership was already transferred or expired. This manager has no
		// authority to release the newer lease.
		releaseErr = nil
	}
	if releaseErr == nil {
		m.invalidateOwnerLeaseIfCurrent(lease)
		m.mu.Lock()
		m.closed = true
		m.mu.Unlock()
	} else {
		// A transient release failure must not silently turn a retryable Close
		// into an unrenewed lease that expires underneath live manager state.
		m.startOwnerLeaseHeartbeat()
	}
	return errors.Join(errors.Join(closeErrors...), releaseErr)
}

// startOwnerLeaseHeartbeat starts a fresh heartbeat generation after a
// previous Close attempt had to stop renewal but could not release the lease.
// Callers serialize lifecycle changes with closeMu and only restart while the
// cached lease still belongs to this manager.
func (m *Manager) startOwnerLeaseHeartbeat() {
	// Close retries and a deferred cancellation restart can converge here.
	// Never create overlapping renewal loops for the same manager.
	if m.leaseDone != nil {
		select {
		case <-m.leaseDone:
			// The previous generation has exited; a replacement is safe.
		default:
			return
		}
	}
	lease := m.ownerLeaseSnapshot()
	if lease == nil || lease.OwnerID != m.ownerID || lease.Revision == 0 || storage.LeaseExpired(lease) {
		return
	}
	leaseCtx, cancel := context.WithCancel(m.parent)
	done := make(chan struct{})
	m.leaseCancel = cancel
	m.leaseDone = done
	go func() {
		defer close(done)
		m.renewOwnerLeaseLoop(leaseCtx)
	}()
}

func (m *Manager) renewOwnerLeaseLoop(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !m.renewOwnerLease(ctx) {
				return
			}
		}
	}
}

// renewOwnerLease performs one heartbeat attempt. It returns false when this
// manager has definitively lost ownership, making that transition terminal for
// the heartbeat loop. Transient store errors are retried on the next tick.
// Keeping one renewal step separate makes lease renewal and fencing-loss
// behavior directly testable without sleeping for a full heartbeat interval.
func (m *Manager) renewOwnerLease(ctx context.Context) bool {
	// Capture the ownership epoch before the store call. A concurrent fenced
	// mutation can invalidate the cached lease while renewal is in flight; a
	// renewal that started in the old epoch must never resurrect that lease.
	previous := m.ownerLeaseSnapshot()
	if previous == nil || previous.OwnerID != m.ownerID || previous.Revision == 0 {
		return false
	}
	lease, err := m.store.RenewOwnerLease(ctx, m.ownerID, m.ownerRole)
	if errors.Is(err, storage.ErrOwnerConflict) || (err == nil && lease == nil) {
		// A late conflict from an older heartbeat must not invalidate a newer
		// lease epoch acquired or published while the store call was in flight.
		if m.invalidateOwnerLeaseIfCurrent(previous) {
			slog.Error("execution owner lease lost; manager is now read-only", slog.String("owner_id", m.ownerID))
			return false
		}
		// The conflict belonged to a superseded request. Continue only while
		// the currently published epoch is still usable; otherwise publish
		// ownership loss for that exact epoch as well.
		return m.continueOwnerLeaseHeartbeat()
	}
	if err != nil {
		if !m.continueOwnerLeaseHeartbeat() {
			return false
		}
		// A transient store error is logged and retried on the next tick.
		// Durable writes remain protected by store-side fencing.
		slog.Warn("could not renew execution owner lease", slog.String("owner_id", m.ownerID), slog.String("error", err.Error()))
		return true
	}
	// Compare and replace under one lock. A separate snapshot check followed
	// by setOwnerLease would leave a window for invalidation between the two.
	return m.replaceOwnerLease(previous, lease)
}


// continueOwnerLeaseHeartbeat verifies the currently published epoch after a
// stale heartbeat response. A newer valid epoch keeps the loop alive; a
// missing, foreign, or expired epoch is invalidated and fails live runtimes.
func (m *Manager) continueOwnerLeaseHeartbeat() bool {
	current := m.ownerLeaseSnapshot()
	if current == nil {
		return false
	}
	if current.OwnerID == m.ownerID &&
		current.Revision != 0 &&
		!storage.LeaseExpired(current) {
		return true
	}
	m.invalidateOwnerLeaseIfCurrent(current)
	return false
}


// ownerConflictHandler binds a runtime's asynchronous conflict callback to
// the exact lease epoch under which that runtime was created.
func (m *Manager) ownerConflictHandler(lease *storage.OwnerLeaseModel) func(error) {
	expected := *lease
	return func(error) {
		m.invalidateOwnerLeaseIfCurrent(&expected)
	}
}

// invalidateOwnerLeaseIfCurrent clears ownership only if the lease still
// matches the epoch whose operation reported a fencing conflict.
func (m *Manager) invalidateOwnerLeaseIfCurrent(expected *storage.OwnerLeaseModel) bool {
	if expected == nil {
		return false
	}
	m.ownerLeaseMu.Lock()
	if m.ownerLease == nil ||
		m.ownerLease.OwnerID != expected.OwnerID ||
		m.ownerLease.Revision != expected.Revision {
		m.ownerLeaseMu.Unlock()
		return false
	}
	// Match setOwnerLease: any previously cached lease represented an
	// ownership epoch this manager was operating under, even if the cached
	// owner identity has since been observed as foreign.
	wasOwner := m.ownerLease.Revision != 0
	m.ownerLease = nil
	m.ownerLeaseMu.Unlock()

	if wasOwner {
		go m.failInstancesOnOwnershipLoss()
	}
	if wasOwner && m.onOwnerChanged != nil {
		m.onOwnerChanged(false)
	}
	return wasOwner
}

// replaceOwnerLease publishes a heartbeat response only while the cached
// ownership epoch still matches the one used to start that heartbeat.
func (m *Manager) replaceOwnerLease(expected, lease *storage.OwnerLeaseModel) bool {
	if expected == nil || lease == nil {
		return false
	}
	// RenewOwnerLease extends expiry without changing the fencing epoch. A
	// mismatched response is not authority to adopt another owner/revision.
	if lease.OwnerID != expected.OwnerID ||
		lease.Revision != expected.Revision ||
		lease.Role != expected.Role ||
		lease.StoreID != expected.StoreID {
		if m.invalidateOwnerLeaseIfCurrent(expected) {
			return false
		}
		return m.continueOwnerLeaseHeartbeat()
	}
	m.ownerLeaseMu.Lock()
	if m.ownerLease == nil ||
		m.ownerLease.OwnerID != expected.OwnerID ||
		m.ownerLease.Revision != expected.Revision {
		m.ownerLeaseMu.Unlock()
		return false
	}
	wasOwner := m.ownerLease.OwnerID == m.ownerID && m.ownerLease.Revision != 0
	isOwner := lease.OwnerID == m.ownerID &&
		lease.Revision != 0 &&
		!storage.LeaseExpired(lease)
	if isOwner {
		copy := *lease
		m.ownerLease = &copy
	} else {
		// A delayed successful response can already be expired by the time it
		// returns. Do not retain it as the manager's current lease.
		m.ownerLease = nil
	}
	m.ownerLeaseMu.Unlock()

	if wasOwner && !isOwner {
		go m.failInstancesOnOwnershipLoss()
	}
	if wasOwner != isOwner && m.onOwnerChanged != nil {
		m.onOwnerChanged(isOwner)
	}
	return isOwner
}

// enforceOwner checks that the current process is the lease owner. If not, it
// returns ErrOwnerConflict and the caller must not proceed with the mutation.
func (m *Manager) enforceOwner() error {
	lease := m.ownerLeaseSnapshot()
	if lease == nil {
		return storage.ErrOwnerConflict
	}
	if m.ownerID != lease.OwnerID || lease.Revision == 0 {
		// A foreign cached owner is already sufficient evidence of ownership
		// loss. Publish the transition instead of leaving live runtimes active
		// until a later heartbeat or fenced mutation observes the conflict.
		m.invalidateOwnerLeaseIfCurrent(lease)
		return storage.ErrOwnerConflict
	}
	if storage.LeaseExpired(lease) {
		m.invalidateOwnerLeaseIfCurrent(lease)
		return storage.ErrOwnerConflict
	}
	// The cached expiry is only a fast local guard. The store is authoritative:
	// a higher-preference process may have preempted this manager since its last
	// heartbeat, so every manager mutation rechecks the current fencing epoch.
	if err := m.store.ClaimFencing(m.parent, m.ownerID, lease.Revision); err != nil {
		if errors.Is(err, storage.ErrOwnerConflict) {
			m.invalidateOwnerLeaseIfCurrent(lease)
		}
		return err
	}
	return nil
}

// ownerFence returns the manager's current fencing identity. Callers must
// use it inside the same transaction as every durable state mutation.
func (m *Manager) ownerFence() (string, uint64, error) {
	lease := m.ownerLeaseSnapshot()
	if lease == nil || storage.LeaseExpired(lease) || lease.OwnerID != m.ownerID || lease.Revision == 0 {
		// A locally invalid lease is already sufficient evidence that this
		// manager must stop its live runtimes. Do not wait for a store mutation
		// or the next heartbeat to publish the ownership transition.
		if lease != nil {
			m.invalidateOwnerLeaseIfCurrent(lease)
		}
		return "", 0, storage.ErrOwnerConflict
	}
	return m.ownerID, lease.Revision, nil
}

// saveMetadata writes instance metadata with an atomic store-owner check.
func (m *Manager) saveMetadata(ctx context.Context, rec metadata) error {
	ownerID, revision, err := m.ownerFence()
	if err != nil {
		return err
	}
	err = m.metadata.SaveFenced(ctx, rec, ownerID, revision)
	if errors.Is(err, storage.ErrOwnerConflict) {
		// Scope the store conflict to the exact fencing revision used by this
		// write; a newer cached epoch must not be invalidated by a late result.
		m.invalidateOwnerLeaseIfCurrent(&storage.OwnerLeaseModel{OwnerID: ownerID, Revision: revision})
	}
	return err
}

// persistFailedInstance records runtime-owned failure after Instance.Stop has
// drained all goroutines and resources. The manager lock orders this write after
// initial GetOrCreate metadata publication and prevents a stale replacement from
// overwriting the record for a newer instance with the same ID.
func (m *Manager) persistFailedInstance(inst *Instance) error {
	if inst == nil || inst.Status() != StatusFailed {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.instancesByID[inst.ID]
	if !ok || current != inst {
		// Do not resurrect metadata after Remove (or let a detached stale
		// instance overwrite a replacement). A live manager entry is the
		// authority for whether this callback may publish terminal state.
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return m.saveMetadata(ctx, recordFor(inst, StatusFailed))
}

// recoverInstance rebuilds the runtime for an instance that has unfinished
// durable work, attaches every execution to it, and starts it. The metadata-only
// instance restored earlier remains in the maps if any step fails, so a failed
// recovery does not pretend the runtime is live.
func (m *Manager) recoverInstance(
	ctx context.Context,
	rec metadata,
	reg assembly.RegisteredAssembly,
	executions []*execution.Execution,
	byID map[core.ID]*execution.Execution,
	execStore *execution.ExecutionStore,
) error {
	// Enforce owner lease: only the lease owner may recover this instance.
	if err := m.enforceOwner(); err != nil {
		return fmt.Errorf("recover instance: %w", err)
	}
	lease := m.ownerLeaseSnapshot()
	if lease == nil || lease.OwnerID != m.ownerID || lease.Revision == 0 || storage.LeaseExpired(lease) {
		// Ownership can expire between enforceOwner and this snapshot. Publish
		// that local loss before returning from recovery admission.
		m.invalidateOwnerLeaseIfCurrent(lease)
		return storage.ErrOwnerConflict
	}
	execOpt, err := withExecutors(reg)
	if err != nil {
		return fmt.Errorf("recover instance %s: %w", rec.ID, err)
	}
	inst, err := New(
		m.parent,
		rec.ID,
		reg.Key,
		&reg.Assembly,
		m.workers,
		m.store,
		execOpt,
		WithDetachedDrainTimeout(m.detachedDrainTimeout),
		WithBuiltinPolicy(m.builtinPolicy),
		WithDurability(m.durability),
		WithExecutionPolicy(m.executionPolicy),
		WithOwner(m.ownerID),
		WithLeaseRevision(lease.Revision),
		WithFailureHandler(m.persistFailedInstance),
		WithOwnerConflictHandler(m.ownerConflictHandler(lease)),
	)
	if err != nil {
		return fmt.Errorf("create recovery instance %s: %w", rec.ID, err)
	}
	inst.createdAt = rec.CreatedAt

	// Roots first: a detached task's pending input comes from its parent's
	// recorded params, so the parent must be attached before the task.
	for _, exec := range executions {
		if exec.ParentExecutionID != "" {
			continue
		}
		if err := inst.RecoverExecution(ctx, exec, inst.Blueprint, nil); err != nil {
			return m.abortRecoveryInstance(inst, fmt.Errorf("recover execution %s on instance %s: %w", exec.ID, rec.ID, err))
		}
	}
	for _, exec := range executions {
		if exec.ParentExecutionID == "" {
			continue
		}
		if exec.DetachedCapabilityID == "" {
			return m.abortRecoveryInstance(inst, fmt.Errorf("recover detached task %s on instance %s: task has no origin capability", exec.ID, rec.ID))
		}
		scope, ok := inst.Blueprint.Detached[exec.DetachedCapabilityID]
		if !ok {
			return m.abortRecoveryInstance(inst, fmt.Errorf("recover detached task %s on instance %s: capability %s has no detached scope", exec.ID, rec.ID, exec.DetachedCapabilityID))
		}
		var pendingInput map[string]any
		if exec.Status() == execution.StatusPending {
			parent := byID[exec.ParentExecutionID]
			if parent == nil {
				parent, err = execStore.Get(ctx, exec.ParentExecutionID)
				if err != nil {
					return m.abortRecoveryInstance(inst, fmt.Errorf("recover detached task %s: load parent %s: %w", exec.ID, exec.ParentExecutionID, err))
				}
			}
			pendingInput = parent.Params(exec.DetachedCapabilityID)
		}
		if err := inst.RecoverExecution(ctx, exec, scope, pendingInput); err != nil {
			return m.abortRecoveryInstance(inst, fmt.Errorf("recover detached task %s on instance %s: %w", exec.ID, rec.ID, err))
		}
	}

	if err := inst.Start(); err != nil {
		return m.abortRecoveryInstance(inst, fmt.Errorf("start recovered instance %s: %w", rec.ID, err))
	}

	m.mu.Lock()
	lease = m.ownerLeaseSnapshot()
	if lease == nil || lease.OwnerID != m.ownerID || lease.Revision == 0 || storage.LeaseExpired(lease) {
		m.mu.Unlock()
		// The cached lease became invalid while recovery was assembling and
		// starting this instance. Publish the manager-wide ownership transition
		// as well as failing the unpublished instance; otherwise existing
		// runtimes could continue until a later heartbeat or fenced write.
		m.invalidateOwnerLeaseIfCurrent(lease)
		err := storage.ErrOwnerConflict
		inst.fail(err)
		return m.abortRecoveryInstance(inst, fmt.Errorf("publish recovered instance %s: %w", rec.ID, err))
	}
	if previous, ok := m.instancesByID[rec.ID]; ok {
		delete(m.instancesByKey, previous.Key)
	}
	m.instancesByID[rec.ID] = inst
	m.instancesByKey[inst.Key] = inst
	m.mu.Unlock()

	if err := m.saveMetadata(ctx, recordFor(inst, inst.Status())); err != nil {
		// Do not leak a live scheduler when recovery cannot durably publish its
		// running state. In particular, a fencing conflict must fail closed.
		inst.fail(err)
		return m.abortRecoveryInstance(inst, fmt.Errorf("persist recovered instance metadata for %s: %w", inst.ID, err))
	}
	return nil
}

// abortRecoveryInstance joins shutdown failures and registers any runtime that
// did not reach a terminal state. NewManager's failed-startup cleanup can then
// retry its shutdown and, critically, retain the owner lease if it is still live.
func (m *Manager) abortRecoveryInstance(inst *Instance, cause error) error {
	stopErr := inst.Stop()
	status := inst.Status()
	if status == StatusRunning || status == StatusStarting || status == StatusStopping {
		m.mu.Lock()
		m.instancesByID[inst.ID] = inst
		m.instancesByKey[inst.Key] = inst
		m.mu.Unlock()
		cause = errors.Join(cause, fmt.Errorf(
			"recovery instance %s remains %s after shutdown attempt",
			inst.ID, status,
		))
	}
	if stopErr != nil {
		cause = errors.Join(cause, fmt.Errorf("stop recovery instance %s: %w", inst.ID, stopErr))
	}
	return cause
}

func (m *Manager) Get(key protocol.InstanceKey) (*Instance, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	i, ok := m.instancesByKey[key]
	return i, ok
}

func (m *Manager) GetByID(id string) (*Instance, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	i, ok := m.instancesByID[id]
	return i, ok
}

// Resolve returns the live runtime for key without creating it. An exact key
// matches directly; a partial key (name, name:version, or one carrying a hash
// or env) is resolved through the registered assemblies so version-without-hash
// addresses the most recently registered artifact. Returns false when no
// instance exists for the key.
func (m *Manager) Resolve(ctx context.Context, key protocol.InstanceKey) (*Instance, bool, error) {
	m.mu.RLock()
	if i, ok := m.instancesByKey[key]; ok {
		m.mu.RUnlock()
		return i, true, nil
	}
	m.mu.RUnlock()

	reg, err := m.assemblies.Resolve(ctx, key)
	if errors.Is(err, storage.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if i, ok := m.instancesByKey[reg.Key]; ok {
		return i, true, nil
	}
	return nil, false, nil
}

// ErrMissingResultContract reports that a completed execution has no frozen
// result contract to resolve. A zero result would present an unresolved
// execution as a successful empty result, so readers must surface this instead.
var ErrMissingResultContract = errors.New("execution has no result contract")

// ResolveExecutionResult resolves the durable Assembly result for an execution
// by its execution ID. It loads the durable execution snapshot, recompiles the
// blueprint from the immutable assembly artifact the execution recorded, and
// resolves the result through that frozen contract. It never re-executes work
// and never inspects the live scheduler, event stream, or lease: a frontend may
// answer from durable state after the owning process is gone. Instance
// visibility and caller authorization remain the transport handler's
// responsibility, as they are for the other execution read endpoints.
//
// Resolution rules:
//
//   - A completed successful execution returns status and result.
//   - A failed or cancelled execution returns status and its terminal error,
//     with no fabricated success result. An execution failure is a result.
//   - A non-terminal execution returns core.ErrNotTerminal, which the caller
//     translates to HTTP 409 Conflict so the same endpoint can be polled.
//   - An unknown execution ID returns storage.ErrNotFound (HTTP 404).
//   - A completed execution with no frozen result contract returns
//     ErrMissingResultContract rather than an empty successful result.
func (m *Manager) ResolveExecutionResult(ctx context.Context, executionID string) (protocol.ExecutionResultResponse, error) {
	return m.resolveExecutionResult(ctx, "", executionID)
}

// ResolveExecutionResultForInstance verifies the durable execution's owning
// instance before compiling its frozen result contract. A cross-instance ID
// probe is indistinguishable from an unknown execution and cannot trigger
// result-resolution work for another instance.
func (m *Manager) ResolveExecutionResultForInstance(ctx context.Context, instanceID, executionID string) (protocol.ExecutionResultResponse, error) {
	if instanceID == "" {
		return protocol.ExecutionResultResponse{}, fmt.Errorf("%w: empty instance id", storage.ErrNotFound)
	}
	return m.resolveExecutionResult(ctx, instanceID, executionID)
}

func (m *Manager) resolveExecutionResult(ctx context.Context, expectedInstanceID, executionID string) (protocol.ExecutionResultResponse, error) {
	if executionID == "" {
		return protocol.ExecutionResultResponse{}, fmt.Errorf("%w: empty execution id", storage.ErrNotFound)
	}
	exec, err := execution.NewExecutionStore(m.store).Get(ctx, core.ID(executionID))
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return protocol.ExecutionResultResponse{}, fmt.Errorf("%w: %s", storage.ErrNotFound, executionID)
		}
		return protocol.ExecutionResultResponse{}, fmt.Errorf("load execution %s: %w", executionID, err)
	}

	if expectedInstanceID != "" && string(exec.InstanceID) != expectedInstanceID {
		return protocol.ExecutionResultResponse{}, fmt.Errorf("%w: %s", storage.ErrNotFound, executionID)
	}

	status := exec.Status()
	response := protocol.ExecutionResultResponse{
		ExecutionID: string(exec.ID),
		InstanceID:  string(exec.InstanceID),
		Status:      string(status),
	}
	if attemptID, _ := exec.AttemptIdentity(); attemptID != "" {
		response.AttemptID = string(attemptID)
	}
	if completedAt := exec.CompletedAt(); !completedAt.IsZero() {
		completedAt = completedAt.UTC()
		response.CompletedAt = &completedAt
	}

	// Terminal status decides the shape of the response before any result
	// work: a failed execution does not need a resolvable result contract, and
	// a running one must not be reported as a partial result.
	switch status {
	case execution.StatusFailed, execution.StatusCancelled:
		response.Error = &protocol.ExecutionError{
			Code:    string(status),
			Message: exec.Error(),
		}
		return response, nil
	case execution.StatusCompleted:
		// Fall through to result resolution below.
	default:
		return protocol.ExecutionResultResponse{}, fmt.Errorf("%w: execution %s is %s", core.ErrNotTerminal, executionID, status)
	}

	if err := m.attachFrozenBlueprint(ctx, exec); err != nil {
		return protocol.ExecutionResultResponse{}, err
	}
	result, err := exec.ResolveAssemblyResult()
	if err != nil {
		if errors.Is(err, core.ErrNotTerminal) {
			return protocol.ExecutionResultResponse{}, fmt.Errorf(
				"%w: execution %s result contract references values absent from its durable snapshot: %w",
				ErrMissingResultContract, executionID, err,
			)
		}
		return protocol.ExecutionResultResponse{}, fmt.Errorf("resolve assembly result for execution %s: %w", executionID, err)
	}
	// ResolveAssemblyResult returns nil only when no result contract was
	// compiled. A declared contract with zero fields produces an empty map.
	if result == nil {
		return protocol.ExecutionResultResponse{}, fmt.Errorf("%w: execution %s", ErrMissingResultContract, executionID)
	}
	response.Result = result
	return response, nil
}

// attachFrozenBlueprint restores the result contract a durable execution was
// created with. The blueprint is intentionally not persisted with the snapshot,
// so the exact artifact identity carried by the execution is resolved and
// compiled here; a newer registration for the same version cannot change the
// result the caller sees.
func (m *Manager) attachFrozenBlueprint(ctx context.Context, exec *execution.Execution) error {
	key := protocol.InstanceKey{
		AssemblyID: exec.AssemblyID,
		Version:    exec.Version,
		Hash:       exec.Hash,
		Env:        exec.Env,
	}
	if key.AssemblyID == "" || key.Version == "" {
		return fmt.Errorf("%w: execution %s has no immutable assembly identity", ErrMissingResultContract, exec.ID)
	}
	reg, err := m.assemblies.Resolve(ctx, key)
	if err != nil {
		return fmt.Errorf("resolve frozen assembly %s for execution %s: %w", key.String(), exec.ID, err)
	}

	m.blueprintMu.Lock()
	blueprint, err := m.blueprintCompiler.Compile(reg.Assembly)
	m.blueprintMu.Unlock()
	if err != nil {
		return fmt.Errorf("compile frozen assembly %s for execution %s: %w", key.String(), exec.ID, err)
	}
	if exec.DetachedCapabilityID != "" {
		scope, ok := blueprint.Detached[exec.DetachedCapabilityID]
		if !ok {
			return fmt.Errorf("%w: execution %s has no detached scope for capability %s", ErrMissingResultContract, exec.ID, exec.DetachedCapabilityID)
		}
		blueprint = scope
	}
	exec.AttachBlueprint(blueprint)
	return nil
}

// GetOrCreate returns the live runtime for key, lazily constructing it from
// the durable RegisteredAssembly when it is not already running. Registration
// itself never creates an instance; this is the only entry point that does.
// The key may be partial (assemblyID, assemblyID:latest, assemblyID:version); it is
// resolved to its canonical form first so every addressing style shares the
// same runtime.
func (m *Manager) GetOrCreate(ctx context.Context, key protocol.InstanceKey) (*Instance, bool, error) {
	m.mu.RLock()
	closing := m.closing || m.closed
	m.mu.RUnlock()
	if closing {
		return nil, false, ErrManagerClosed
	}
	if err := m.enforceOwner(); err != nil {
		return nil, false, err
	}
	lease := m.ownerLeaseSnapshot()
	if lease == nil {
		return nil, false, storage.ErrOwnerConflict
	}
	reg, err := m.assemblies.Get(ctx, key)
	if err != nil {
		return nil, false, err
	}
	canonical := reg.Key

	m.mu.RLock()
	if m.closing || m.closed {
		m.mu.RUnlock()
		return nil, false, ErrManagerClosed
	}
	previous, ok := m.instancesByKey[canonical]
	m.mu.RUnlock()
	if ok && (previous.Status() == StatusRunning || previous.Status() == StatusStarting) {
		return previous, false, nil
	}

	m.mu.Lock()
	if m.closing || m.closed {
		m.mu.Unlock()
		return nil, false, ErrManagerClosed
	}
	// Ownership may have been revoked while the immutable assembly was
	// loading. Do not start a runtime if the heartbeat has already published
	// that loss; the fenced metadata write remains the final race-safe guard.
	lease = m.ownerLeaseSnapshot()
	if lease == nil || lease.OwnerID != m.ownerID || lease.Revision == 0 || storage.LeaseExpired(lease) {
		m.mu.Unlock()
		// The cached lease may expire while the assembly is being loaded,
		// before the heartbeat publishes the loss. Clear it outside m.mu so
		// ownership callbacks and instance shutdown cannot re-enter this lock.
		m.invalidateOwnerLeaseIfCurrent(lease)
		return nil, false, storage.ErrOwnerConflict
	}

	id := core.NewID("inst_")
	if previous, ok := m.instancesByKey[canonical]; ok {
		id = core.ID(previous.ID)
		delete(m.instancesByKey, canonical)
		delete(m.instancesByID, previous.ID)
	}

	execOpt, err := withExecutors(reg)
	if err != nil {
		m.mu.Unlock()
		return nil, false, err
	}
	i, err := New(m.parent, string(id), canonical, &reg.Assembly, m.workers, m.store,
		execOpt, WithDetachedDrainTimeout(m.detachedDrainTimeout), WithBuiltinPolicy(m.builtinPolicy), WithDurability(m.durability),
		WithExecutionPolicy(m.executionPolicy),
		WithOwner(m.ownerID),
		WithLeaseRevision(lease.Revision), WithFailureHandler(m.persistFailedInstance), WithOwnerConflictHandler(m.ownerConflictHandler(lease)))
	if err != nil {
		m.mu.Unlock()
		return nil, false, err
	}
	if err := i.Start(); err != nil {
		m.mu.Unlock()
		return nil, false, err
	}

	m.instancesByKey[canonical] = i
	m.instancesByID[string(id)] = i
	if err := m.saveMetadata(ctx, recordFor(i, i.Status())); err != nil {
		delete(m.instancesByKey, canonical)
		delete(m.instancesByID, string(id))
		m.mu.Unlock()
		stopErr := i.Stop()
		return nil, false, errors.Join(
			fmt.Errorf("persist instance metadata for %s: %w", i.ID, err),
			stopErr,
		)
	}
	m.mu.Unlock()
	return i, true, nil
}

func (m *Manager) List(opts protocol.ListOptions) []*Instance {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make([]*Instance, 0, len(m.instancesByID))

	for _, i := range m.instancesByID {
		if opts.All {
			result = append(result, i)
		} else if opts.Status != "" {
			if string(i.Status()) == opts.Status {
				result = append(result, i)
			}
		} else {
			if i.Status() != StatusStopped && i.Status() != StatusFailed {
				result = append(result, i)
			}
		}
	}

	sortInstancesByID(result)
	return result
}

// withExecutors decodes the frozen executor set from the registered assembly's
// opaque configuration so non-core executors can be launched.
func withExecutors(reg assembly.RegisteredAssembly) (Option, error) {
	resolved, err := plugin.DecodeResolvedExecutors(reg.ExecutionConfigurations)
	if err != nil {
		return nil, fmt.Errorf("decode resolved executors for %s: %w", reg.Key.String(), err)
	}
	return WithResolvedExecutors(resolved), nil
}

func (m *Manager) Stop(ctx context.Context, id string) error {
	release, err := m.acquireMutation(ctx)
	if err != nil {
	return err
	}
	defer release()
	if err := m.enforceOwner(); err != nil {
		return err
	}
	m.mu.RLock()
	i, ok := m.instancesByID[id]
	m.mu.RUnlock()
	if !ok {
		return fmt.Errorf("instance %s not found", id)
	}

	lease := m.ownerLeaseSnapshot()
	if err := i.Stop(); err != nil {
		if errors.Is(err, storage.ErrOwnerConflict) {
			m.invalidateOwnerLeaseIfCurrent(lease)
		}
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.saveMetadata(ctx, recordFor(i, i.Status())); err != nil {
		return fmt.Errorf("persist instance metadata for %s: %w", i.ID, err)
	}
	return nil
}

// Remove stops and removes the instance addressed by target (an instance ID
// or a colon-encoded assembly key). The instance's executions and events are
// deleted along with its durable metadata. Unless force is set, removal is
// refused while the instance owns unfinished executions.
func (m *Manager) Remove(ctx context.Context, target string, force bool) (removed bool, err error) {
	release, err := m.acquireMutation(ctx)
	if err != nil {
	return false, err
	}
	defer release()
	if err := m.enforceOwner(); err != nil {
		return false, err
	}
	if strings.HasPrefix(strings.TrimSpace(target), "inst_") {
		var inst *Instance
		inst, ok := m.GetByID(target)
		if !ok {
			return false, nil
		}
		return true, m.removeInstance(ctx, inst, force)
	}

	key, err := protocol.ParseKey(target)
	if err != nil {
		return false, fmt.Errorf("invalid instance target %q: %w", target, err)
	}
	inst, ok, err := m.Resolve(ctx, key)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}
	return true, m.removeInstance(ctx, inst, force)
}

// removeInstance deletes an instance's runtime, executions, events and
// metadata. It is safe for both live and metadata-only (restored) instances.
// All deletions are performed atomically in a single storage transaction when
// possible; in-memory state is only removed after successful commit.
func (m *Manager) removeInstance(ctx context.Context, inst *Instance, force bool) error {
	if !force {
		if err := refuseActiveExecutions(ctx, inst); err != nil {
			return err
		}
	}
	leaseBeforeStop := m.ownerLeaseSnapshot()
	if err := inst.Stop(); err != nil {
		if errors.Is(err, storage.ErrOwnerConflict) {
			m.invalidateOwnerLeaseIfCurrent(leaseBeforeStop)
		}
		return err
	}

	executions, err := inst.ListExecutions(ctx)
	if err != nil {
		return fmt.Errorf("list executions for instance %s: %w", inst.ID, err)
	}

	var keys []string
	for _, exec := range executions {
		k, err := storage.Key("executions", string(exec.ID))
		if err != nil {
			return err
		}
		keys = append(keys, k)
	}
	mkey, err := storage.Key("instances", inst.ID)
	if err != nil {
		return err
	}
	keys = append(keys, mkey)

	ownerID, ownerRevision, err := m.ownerFence()
	if err != nil {
		return err
	}
	if err := m.store.WithTx(ctx, func(tx storage.Tx) error {
		if err := storage.ClaimFencingTx(ctx, tx, ownerID, ownerRevision); err != nil {
			return err
		}
		// Discover and delete event records in the same transaction as the
		// owner fence and execution/instance snapshots. This avoids a stale
		// list followed by an unfenced best-effort delete after commit.
		for _, exec := range executions {
			prefix, err := storage.Prefix("events", string(exec.ID))
			if err != nil {
				return err
			}
			eventKeys, err := tx.List(ctx, prefix)
			if err != nil {
				return fmt.Errorf("list events for execution %s on %s: %w", exec.ID, inst.ID, err)
			}
			keys = append(keys, eventKeys...)
		}
		for _, k := range keys {
			if err := tx.Delete(ctx, k); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		if errors.Is(err, storage.ErrOwnerConflict) {
			m.invalidateOwnerLeaseIfCurrent(&storage.OwnerLeaseModel{OwnerID: ownerID, Revision: ownerRevision})
		}
		return err
	}
	m.mu.Lock()
	delete(m.instancesByID, inst.ID)
	delete(m.instancesByKey, inst.Key)
	m.mu.Unlock()
	return nil
}

// RemoveByAssembly stops and removes every instance whose key addresses the
// given assembly, optionally scoped to the key's version. Returns the number of
// instances removed. Unless force is set, removal is refused when any matching
// instance still owns unfinished executions.
func (m *Manager) RemoveByAssembly(ctx context.Context, key protocol.InstanceKey, force bool) (int, error) {
	release, err := m.acquireMutation(ctx)
	if err != nil {
	return 0, err
	}
	defer release()
	if err := m.enforceOwner(); err != nil {
		return 0, err
	}
	m.mu.RLock()
	var matches []*Instance
	for _, inst := range m.instancesByID {
		if inst.Key.AssemblyID != key.AssemblyID {
			continue
		}
		if key.Version != "" && key.Version != protocol.VersionLatest && inst.Key.Version != key.Version {
			continue
		}
		matches = append(matches, inst)
	}
	m.mu.RUnlock()
	sortInstancesByID(matches)

	if !force {
		for _, inst := range matches {
			if err := refuseActiveExecutions(ctx, inst); err != nil {
				return 0, err
			}
		}
	}
	for _, inst := range matches {
		if err := m.removeInstance(ctx, inst, force); err != nil {
			return 0, err
		}
	}
	return len(matches), nil
}

// refuseActiveExecutions protects execution history that a live or recoverable
// execution still depends on. Stopping the instance would otherwise sweep those
// executions to failed before their records are deleted.
func refuseActiveExecutions(ctx context.Context, inst *Instance) error {
	executions, err := inst.ListExecutions(ctx)
	if err != nil {
		return fmt.Errorf("list executions for instance %s: %w", inst.ID, err)
	}
	active := 0
	for _, exec := range executions {
		if !exec.IsTerminal() {
			active++
		}
	}
	if active > 0 {
		return fmt.Errorf("%w: instance %s has %d unfinished execution(s); use --force to remove it and their history", ErrActiveExecutions, inst.ID, active)
	}
	return nil
}

// Clear stops and removes every tracked instance. Unless force is set, clearing
// is refused when any instance still owns unfinished executions.
func (m *Manager) Clear(ctx context.Context, force bool) error {
	release, err := m.acquireMutation(ctx)
	if err != nil {
	return err
	}
	defer release()
	if err := m.enforceOwner(); err != nil {
		return err
	}
	m.mu.RLock()
	instances := make([]*Instance, 0, len(m.instancesByID))
	for _, inst := range m.instancesByID {
		instances = append(instances, inst)
	}
	m.mu.RUnlock()
	sortInstancesByID(instances)

	if !force {
		for _, inst := range instances {
			if err := refuseActiveExecutions(ctx, inst); err != nil {
				return err
			}
		}
	}

	var failures []error
	for _, inst := range instances {
		if err := m.removeInstance(ctx, inst, force); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
