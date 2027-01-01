package instance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/analytics"
	"github.com/xiron-runtime/xiron/runtime/internal/contracts"
	"github.com/xiron-runtime/xiron/runtime/internal/data"
	"github.com/xiron-runtime/xiron/runtime/internal/event"
	"github.com/xiron-runtime/xiron/runtime/internal/execution"
	"github.com/xiron-runtime/xiron/runtime/internal/execution/engine"
	"github.com/xiron-runtime/xiron/runtime/internal/execution/reconciler"
	"github.com/xiron-runtime/xiron/runtime/internal/execution/scheduler"
	"github.com/xiron-runtime/xiron/runtime/internal/planner"
	"github.com/xiron-runtime/xiron/runtime/internal/plugin"
	"github.com/xiron-runtime/xiron/runtime/internal/registry"
	"github.com/xiron-runtime/xiron/runtime/internal/resolver"
	"github.com/xiron-runtime/xiron/runtime/internal/runtimeconfig"
	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	"github.com/xiron-runtime/xiron/runtime/internal/stream"
	"github.com/xiron-runtime/xiron/runtime/internal/types"
	"github.com/xiron-runtime/xiron/shared/types/builtins"
	shared "github.com/xiron-runtime/xiron/shared/types/core"
	executor "github.com/xiron-runtime/xiron/shared/types/executor"
	"github.com/xiron-runtime/xiron/shared/types/protocol"
)

type Status string

const (
	StatusStarting Status = "starting"
	StatusRunning  Status = "running"
	StatusStopping Status = "stopping"
	StatusStopped  Status = "stopped"
	StatusFailed   Status = "failed"
)

// Option configures an Instance at construction time.
type Option func(*options)

type options struct {
	// resolvedExecutors is the frozen dependency set from the registered
	// assembly. Non-core executors are launched as subprocesses.
	resolvedExecutors []executor.ResolvedExecutor

	// detachedDrainTimeout is how long detached work may keep running after the
	// instance stops. A non-positive value selects the engine default.
	detachedDrainTimeout time.Duration

	// builtinPolicy bounds the built-in executors this instance
	// registers.
	builtinPolicy builtins.Policy

	// durability is the execution durability mode. Controls recovery behavior.
	Durability string

	// executionPolicy is the deployment-level policy for waits, their due
	// timers, and execution lifetime. When unset the canonical defaults are used.
	executionPolicy    runtimeconfig.ExecutionPolicy
	executionPolicySet bool

	// ownerRole is the execution owner role for the manager. The role
	// determines lease preference: project runtime wins over daemon. If not set,
	// the default role is OwnerRoleProject.
	ownerRole storage.OwnerRole

	// onOwnerChanged reports transitions into or out of execution
	// ownership. Hosts can use it to keep discovery metadata accurate.
	onOwnerChanged func(bool)

	// onFailure persists the terminal failed state after runtime cleanup.
	onFailure func(*Instance) error

	// onOwnerConflict publishes store-side fencing failures to the manager so
	// sibling runtimes stop immediately rather than waiting for the heartbeat.
	onOwnerConflict func(error)

	// ownerID is the execution-owner lease holder this instance uses when
	// fencing transition commits and dispatch-intent claims. When empty in
	// durable mode the instance acquires the store lease itself; when supplied
	// (by the manager that owns the store lease) it is used directly.
	ownerID string

	// leaseRevision is the execution-owner lease revision this instance claims
	// when fencing transitions. It is supplied by the manager that owns the
	// store lease, or by the instance when it acquires the lease itself.
	leaseRevision uint64
}

// WithResolvedExecutors supplies the frozen executor set persisted with the
// assembly's registration.
func WithResolvedExecutors(resolved []executor.ResolvedExecutor) Option {
	return func(o *options) {
		o.resolvedExecutors = resolved
	}
}

// WithDetachedDrainTimeout sets how long detached capability work may continue
// after the instance stops. Detached work outlives its caller by design, so
// draining it is bounded rather than unlimited; a non-positive duration selects
// the engine default.
func WithDetachedDrainTimeout(timeout time.Duration) Option {
	return func(o *options) {
		o.detachedDrainTimeout = timeout
	}
}

// WithBuiltinPolicy sets the policy the built-in executors run
// under.
//
// The policy bounds what the built-ins may reach: the directories they may
// read, the programs they may run, the hosts they may contact. It is
// resolved against the compiled-in ceilings when the runtimes are registered,
// so a policy that reaches the runtime from outside cannot widen what a
// capability may do.
func WithBuiltinPolicy(policy builtins.Policy) Option {
	return func(o *options) {
		o.builtinPolicy = policy
	}
}

// WithDurability sets the execution durability mode for the instance.
// Valid values are "none", "history", and "durable".
func WithDurability(d string) Option {
	return func(o *options) {
		o.Durability = d
	}
}

// WithExecutionPolicy supplies the resolved deployment policy governing wait
// deadlines, due-timer cadence, and maximum execution lifetime. It is set by
// the host from runtimeconfig.ResolveExecutionPolicy; callers must not build a
// policy from unvalidated input.
func WithExecutionPolicy(policy runtimeconfig.ExecutionPolicy) Option {
	return func(o *options) {
		o.executionPolicy = policy
		o.executionPolicySet = true
	}
}

// WithOwnerRole sets the execution owner role for the manager. The role
// determines lease preference: project runtime wins over daemon. If not set,
// the default role is OwnerRoleProject.
func WithOwnerRole(role storage.OwnerRole) Option {
	return func(o *options) {
		o.ownerRole = role
	}
}

// WithOwnerStateChangeHandler registers a callback for manager ownership
// transitions. The callback runs after the manager releases its lease lock.
func WithOwnerStateChangeHandler(handler func(bool)) Option {
	return func(o *options) {
		o.onOwnerChanged = handler
	}
}

// WithFailureHandler registers manager-owned persistence for runtime failures.
// The handler runs after all runtime goroutines and resources have been drained.
func WithFailureHandler(handler func(*Instance) error) Option {
	return func(o *options) { o.onFailure = handler }
}

// WithOwnerConflictHandler registers the manager callback for store fencing
// conflicts surfaced by any instance-owned runtime component.
func WithOwnerConflictHandler(handler func(error)) Option {
	return func(o *options) { o.onOwnerConflict = handler }
}

// WithOwner sets the execution-owner lease holder this instance uses when
// fencing transition commits and dispatch-intent claims. When empty in
// durable mode the instance acquires the store lease itself; when supplied
// (by the manager that owns the store lease) it is used directly.
func WithOwner(id string) Option {
	return func(o *options) {
		o.ownerID = id
	}
}

// WithLeaseRevision sets the execution-owner lease revision this instance
// claims when fencing transitions. It must match the store's current owner
// lease revision. It is supplied by the manager that owns the store lease,
// or by the instance when it acquires the lease itself.
func WithLeaseRevision(revision uint64) Option {
	return func(o *options) {
		o.leaseRevision = revision
	}
}

type Instance struct {
	ID        string
	Key       protocol.InstanceKey
	Blueprint *types.ExecutionBlueprint

	mu          sync.RWMutex
	admissionMu sync.RWMutex
	wg          sync.WaitGroup
	status      Status
	stopDone    chan struct{}
	stopErr     error
	failureErr  error
	onFailure   func(*Instance) error
	onOwnerConflict func(error)

	ctx       context.Context
	cancel    context.CancelFunc
	bus       *event.Bus
	createdAt time.Time

	store      contracts.ExecutionRepository
	eventStore *event.Store
	scopes     *execution.ScopeRegistry

	scheduler *scheduler.Scheduler
	engine    *engine.ExecutorEngine

	registry *registry.Registry

	analytics *analytics.Analytics

	execPersister *executionPersister

	// durability is the execution durability mode. In "none" mode execution
	// and event history live only in memory; in "history" mode the event-driven
	// execution persister persists snapshots; in "durable" mode the scheduler
	// owns transition persistence.
	durability string

	// ownerID and leaseRevision bind durable execution mutations to the
	// manager's store-scoped execution-owner lease.
	ownerID       string
	leaseRevision uint64

	// readOnly marks metadata-only instances restored by a manager that does
	// not own the shared store. Such instances may be inspected but cannot
	// stop, execute, cancel, recover, or deliver signals.
	readOnly bool

	// executionPolicy is the resolved deployment policy this instance applies.
	// It is stored so the host owns wait deadlines and maximum lifetimes without
	// leaking configuration into the engine or the scheduler.
	executionPolicy runtimeconfig.ExecutionPolicy

	// timerPollInterval is the cadence of the durable-only timer poll loop. It
	// comes from the resolved policy; the scheduler keeps its own fencing lease
	// so only one authority owns that safety bound.
	timerPollInterval time.Duration

	// waitLifecycle is the instance-owned engine wait port. It is nil outside
	// durable mode, where waits remain event-driven.
	waitLifecycle *waitLifecycle

	// dispatchReconciler is the durable-only consumer of ready dispatch intents.
	// It is bound to this instance's bus and started with the host loop; non-durable
	// instances leave it nil because they have no durable intents to republish.
	dispatchReconciler *reconciler.Reconciler
}

func New(
	parent context.Context,
	id string,
	key protocol.InstanceKey,
	assembly *shared.Assembly,
	workers int,
	persistentStore storage.Store,
	opts ...Option,
) (*Instance, error) {
	if assembly == nil {
		return nil, fmt.Errorf("blueprint is required")
	}
	if workers <= 0 {
		workers = 8
	}

	ctx, cancel := context.WithCancel(parent)
	bus := event.NewBus()

	var optsApplied options
	for _, opt := range opts {
		if opt != nil {
			opt(&optsApplied)
		}
	}
	durability, err := NormalizeDurability(optsApplied.Durability)
	if err != nil {
		cancel()
		bus.Close()
		return nil, err
	}
	optsApplied.Durability = durability

	executionPolicy := optsApplied.executionPolicy
	if !optsApplied.executionPolicySet {
		// The resolver is the single authority for defaults. An empty input
		// resolves every field to its canonical value without adding an
		// operator override the caller did not declare.
		var err error
		executionPolicy, err = runtimeconfig.ResolveExecutionPolicy(runtimeconfig.ExecutionPolicyInput{})
		if err != nil {
			cancel()
			bus.Close()
			return nil, fmt.Errorf("resolve default execution policy: %w", err)
		}
	}

	// "none" retains no history. Swap in a process-local store so execution and
	// event persistence still work for in-flight observability, while instance
	// metadata continues to use the caller's store through the manager.
	if durability == DurabilityNone {
		persistentStore = storage.NewMemoryStore()
		// None-mode execution state is process-local and has no shared durable
		// owner lease to claim. Keep the manager's lease on its own metadata
		// boundary, but do not pass it into this ephemeral execution store.
		optsApplied.ownerID = ""
		optsApplied.leaseRevision = 0
	}

	store := execution.NewExecutionStore(persistentStore)
	evtStore := event.NewStore(persistentStore)

	// One registry per instance: every execution under this instance derives its
	// cancellable scope from the instance context, so stopping the instance stops
	// them all, and an individual cancellation stops only its own execution.
	scopes := execution.NewScopeRegistry(ctx)

	reg := registry.New()
	if err := reg.RegisterCoreRuntimes(optsApplied.builtinPolicy); err != nil {
		cancel()
		bus.Close()
		return nil, fmt.Errorf("register core executors: %w", err)
	}

	if err := plugin.RegisterResolvedExecutors(reg, optsApplied.resolvedExecutors); err != nil {
		cancel()
		bus.Close()
		return nil, fmt.Errorf("register resolved executors: %w", err)
	}

	// In durable mode the runtime owns transition persistence: the scheduler
	// commits each transition with its dispatch intents and the engine claims
	// those intents, so the event-driven persister must not also write snapshots.
	// One writer per mode keeps the two from racing on the revision guard.
	durable := durability == DurabilityDurable

	// In durable mode the instance needs an execution-owner identity for
	// fencing transition commits. When the manager supplies one (via
	// WithOwner/WithLeaseRevision) it is used directly; otherwise the instance
	// acquires the store lease itself so standalone instances can commit
	// recovered transitions. Only OwnerRoleProject is used here: the daemon is
	// a frontend and never the execution owner for durable recovery.
	if durable && optsApplied.ownerID == "" {
		acquiredID := string(shared.NewID("inst_"))
		acquired, err := storage.AcquireOwnerLease(persistentStore, ctx, acquiredID, storage.OwnerRoleProject)
		if err != nil {
			cancel()
			bus.Close()
			return nil, fmt.Errorf("acquire execution owner lease: %w", err)
		}
		optsApplied.ownerID = acquiredID
		optsApplied.leaseRevision = acquired.Revision
	}

	var schedOpts []scheduler.Option
	var engineOpts []engine.Option
	if durable {
		// The wait store is the scheduler's authoritative wait/signal/delivery
		// boundary. It is supplied only in durable mode so non-durable behavior
		// stays event-driven and unchanged.
		//
		// The cadence and batch come from the resolved policy. The fencing lease
		// is deliberately omitted: scheduler.TimerPollConfig.validated() is the
		// single authority for it, so a deployment cannot weaken it (ADR ID-3).
		pollConfig := scheduler.TimerPollConfig{
			Interval:  executionPolicy.TimerPollInterval,
			BatchSize: executionPolicy.TimerPollBatchSize,
		}
		schedOpts = append(schedOpts,
			scheduler.WithTransitionCommitter(store),
			scheduler.WithWaitStore(store, pollConfig),
			scheduler.WithOwner(optsApplied.ownerID),
			scheduler.WithLeaseRevision(optsApplied.leaseRevision),
		)
		engineOpts = append(engineOpts, engine.WithTransitionCommitter(store), engine.WithOwner(optsApplied.ownerID), engine.WithLeaseRevision(optsApplied.leaseRevision), engine.WithOwnerConflictHandler(optsApplied.onOwnerConflict))
	}

	// The reconciler shares the durable poll cadence and batch from the resolved
	// policy, but takes its fencing lease from the scheduler's validated authority
	// (ADR 0007 ID-3). Partial policies use the same default authority as the
	// timer loop rather than a host-local literal.
	var dispatchReconciler *reconciler.Reconciler
	if durable {
		defaults := runtimeconfig.DefaultExecutionPolicy()
		interval := executionPolicy.TimerPollInterval
		if interval <= 0 {
			interval = defaults.TimerPollInterval
		}
		batchSize := executionPolicy.TimerPollBatchSize
		if batchSize <= 0 {
			batchSize = defaults.TimerPollBatchSize
		}
		dispatchReconciler, err = reconciler.New(reconciler.Config{
			InstanceID:    shared.ID(id),
			OwnerID:       optsApplied.ownerID,
			OwnerRevision: optsApplied.leaseRevision,
			Interval:      interval,
			BatchSize:     batchSize,
			Lease:         scheduler.DefaultTimerPollConfig().Lease,
		}, store, store, bus)
		if err != nil {
			cancel()
			bus.Close()
			return nil, fmt.Errorf("create dispatch reconciler: %w", err)
		}
	}

	sched, err := scheduler.New(bus, store, scopes, schedOpts...)
	if err != nil {
		cancel()
		bus.Close()
		return nil, fmt.Errorf("create scheduler: %w", err)
	}

	var lifecycle *waitLifecycle
	if durable {
		// The instance owns the wait lifecycle port. It applies the operator's
		// deadline policy and delegates all state and durability decisions to
		// the scheduler. Non-durable instances deliberately keep no lifecycle:
		// a suspend there fails closed and a retry still sleeps inline.
		lifecycle = &waitLifecycle{
			executions:     store,
			scheduler:      sched,
			deadlinePolicy: waitDeadlinePolicy(executionPolicy.WaitDeadlinePolicy),
		}
		engineOpts = append(engineOpts, engine.WithWaitLifecycle(lifecycle))
	}

	celCompiler, err := resolver.NewCELCompiler(resolver.DefaultCELConfig())
	if err != nil {
		cancel()
		bus.Close()
		return nil, fmt.Errorf("create cel compiler: %w", err)
	}

	assemblyCompiler, err := planner.NewCompiler(celCompiler)
	if err != nil {
		cancel()
		bus.Close()
		return nil, fmt.Errorf("create compiler: %w", err)
	}

	blueprint, err := assemblyCompiler.Compile(*assembly)
	if err != nil {
		cancel()
		bus.Close()
		return nil, fmt.Errorf("compile assembly: %w", err)
	}

	execEngine, err := engine.NewExecutorEngine(bus, reg, store, scopes, workers, optsApplied.detachedDrainTimeout, engineOpts...)
	if err != nil {
		cancel()
		bus.Close()
		return nil, fmt.Errorf("create executor engine: %w", err)
	}

	anly, err := analytics.New(bus, slog.Default())
	if err != nil {
		cancel()
		bus.Close()
		return nil, fmt.Errorf("create Analytics engine: %w", err)
	}

	// The persister is the snapshot writer for "none" and "history". Durable
	// mode has the scheduler commit transitions instead, so no persister is
	// created and none runs.
	var persister *executionPersister
	if !durable {
		persister, err = newExecutionPersister(bus, store, optsApplied.ownerID, optsApplied.leaseRevision)
		if err != nil {
			cancel()
			bus.Close()
			return nil, fmt.Errorf("create execution persister: %w", err)
		}
	}

	i := &Instance{
		ID:                 id,
		Key:                key,
		Blueprint:          blueprint,
		status:             StatusStarting,
		ctx:                ctx,
		cancel:             cancel,
		bus:                bus,
		createdAt:          time.Now().UTC(),
		store:              store,
		eventStore:         evtStore,
		scopes:             scopes,
		scheduler:          sched,
		engine:             execEngine,
		registry:           reg,
		analytics:          anly,
		execPersister:      persister,
		durability:         optsApplied.Durability,
		ownerID:            optsApplied.ownerID,
		leaseRevision:      optsApplied.leaseRevision,
		executionPolicy:    executionPolicy,
		timerPollInterval:  executionPolicy.TimerPollInterval,
		waitLifecycle:      lifecycle,
		dispatchReconciler: dispatchReconciler,
		onFailure:          optsApplied.onFailure,
		onOwnerConflict:    optsApplied.onOwnerConflict,
	}

	return i, nil
}

func (i *Instance) Start() error {
	i.mu.Lock()
	if i.status == StatusRunning {
		i.mu.Unlock()
		return nil
	}
	if i.status != StatusStarting {
		status := i.status
		i.mu.Unlock()
		return fmt.Errorf("instance %s cannot start from %s", i.ID, status)
	}

	if i.scheduler == nil || i.engine == nil {
		i.mu.Unlock()
		return fmt.Errorf("instance %s has no runtime; it was restored from metadata", i.ID)
	}

	durable := i.durability == DurabilityDurable
	routines := 4
	if i.execPersister != nil {
		routines++
	}
	if durable {
		// One timer loop and one dispatch reconciler loop; neither overlaps
		// itself, and Stop awaits both before closing the bus.
		routines += 2
	}
	// Add while holding mu: Stop takes the same lock before waiting, so it
	// cannot observe a running instance and begin Wait before this Add.
	i.wg.Add(routines)
	i.status = StatusRunning
	i.mu.Unlock()

	go func() {
		defer i.wg.Done()
		if err := i.analytics.Serve(i.ctx); err != nil {
			i.fail(err)
		}
	}()
	go func() {
		defer i.wg.Done()
		if err := i.scheduler.Run(i.ctx); err != nil {
			i.fail(err)
		}
	}()
	go func() {
		defer i.wg.Done()
		if err := i.engine.Run(i.ctx); err != nil {
			i.fail(err)
		}
	}()
	go func() {
		defer i.wg.Done()
		i.persistEvents(i.ctx)
	}()
	if i.execPersister != nil {
		go func() {
			defer i.wg.Done()
			if err := i.execPersister.Run(i.ctx); err != nil {
				i.fail(fmt.Errorf("execution persistence failed: %w", err))
			}
		}()
	}
	if durable {
		go func() {
			defer i.wg.Done()
			i.pollTimers(i.ctx)
		}()
		go func() {
			defer i.wg.Done()
			if err := i.dispatchReconciler.Run(i.ctx); err != nil {
				i.fail(err)
			}
		}()
	}

	return nil
}

// pollTimers drives the durable wait-timer consumer on the cadence from the
// resolved execution policy. It owns no state: discovery, fencing, commit and
// publication all belong to the scheduler, which bounds every pass. One
// goroutine performs both polls synchronously, so passes cannot overlap, and a
// slow pass simply defers the next tick. Both polls carry this instance's
// identity: even when instances share a store backend, neither can consume
// another's timers or deadlines. The loop exits on context cancellation so Stop
// can await it before closing the store and bus.
func (i *Instance) pollTimers(ctx context.Context) {
	interval := i.timerPollInterval
	if interval <= 0 {
		interval = runtimeconfig.DefaultExecutionPolicy().TimerPollInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// A tick and cancellation can become ready together: the select may
			// choose this branch after Stop cancelled the context. Never start
			// fresh discovery with an already-cancelled context, because Stop is
			// waiting for this goroutine before it closes the store and bus.
			if ctx.Err() != nil {
				return
			}
			if _, err := i.scheduler.PollDueTimers(ctx, shared.ID(i.ID)); err != nil {
				if errors.Is(err, storage.ErrOwnerConflict) {
					i.fail(fmt.Errorf("timer polling lost execution ownership: %w", err))
					return
				}
				slog.Warn("poll due wait timers",
					slog.String("instance", i.ID), slog.String("error", err.Error()))
			}
			if ctx.Err() != nil {
				return
			}
			if _, err := i.scheduler.ExpireExecutionDeadlines(ctx, shared.ID(i.ID)); err != nil {
				if errors.Is(err, storage.ErrOwnerConflict) {
					i.fail(fmt.Errorf("execution deadline expiration lost execution ownership: %w", err))
					return
				}
				slog.Warn("expire execution deadlines",
					slog.String("instance", i.ID), slog.String("error", err.Error()))
			}
		}
	}
}

func (i *Instance) fail(err error) {
	// Transaction-level fencing failures invalidate the manager's ownership
	// epoch, not merely this instance. Centralize propagation here so errors
	// surfaced by the scheduler, engine, event writer, wait lifecycle, and
	// execution snapshot persister all trigger the same manager-wide shutdown.
	if errors.Is(err, storage.ErrOwnerConflict) && i.onOwnerConflict != nil {
		i.onOwnerConflict(err)
	}

	// A runtime component failure invalidates the whole instance. Serialize the
	// transition with execution admission so no durable mutation can begin after
	// the failed state is published.
	i.admissionMu.Lock()
	i.mu.Lock()
	failed := i.status == StatusRunning || i.status == StatusStarting
	if failed {
		i.status = StatusFailed
		if err != nil {
			i.failureErr = err
		}
	}
	i.mu.Unlock()
	i.admissionMu.Unlock()

	// Cancel sibling components and initiate the same drain/resource-release
	// path used by an explicit Stop. Run Stop asynchronously because fail is
	// called from one of the goroutines that Stop must join.
	if failed {
		slog.Error("instance runtime component failed",
			slog.String("instance", i.ID),
			slog.String("error", fmt.Sprint(err)),
		)
		i.cancel()
		go func() {
			if stopErr := i.Stop(); stopErr != nil {
				slog.Error("stop failed instance",
					slog.String("instance", i.ID),
					slog.String("error", stopErr.Error()),
				)
			}
		}()
	}
}

// Failure returns the first runtime component error that failed this instance.
// It remains available after the instance has completed its shutdown drain.
func (i *Instance) Failure() error {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.failureErr
}

func (i *Instance) Stop() error {
	if i.readOnly {
		return storage.ErrOwnerConflict
	}
	// Exclude new execution mutations before publishing the stopping state.
	// Admission methods hold a read lock through their durable write and event
	// publication, so shutdown cannot sweep an execution whose admission is
	// still in progress.
	i.admissionMu.Lock()
	i.mu.Lock()
	if i.status == StatusStopped {
		err := i.stopErr
		i.mu.Unlock()
		i.admissionMu.Unlock()
		return err
	}
	if i.status == StatusStopping {
		done := i.stopDone
		i.mu.Unlock()
		i.admissionMu.Unlock()
		<-done
		i.mu.RLock()
		err := i.stopErr
		i.mu.RUnlock()
		return err
	}
	failed := i.status == StatusFailed
	i.status = StatusStopping
	i.stopDone = make(chan struct{})
	i.mu.Unlock()
	i.admissionMu.Unlock()

	i.cancel()
	// Await the runtime goroutines before sweeping. Cancelling the instance
	// context stops the scheduler, which can no longer report an outcome for an
	// execution it was advancing -- but the engine is still draining detached work
	// and can still record a real completion for it. Sweeping first marked that
	// work failed while it was finishing successfully, and because the scheduler
	// had already exited nothing could ever correct the record.
	//
	// The wait is bounded: the engine gives each detached task at most
	// detachedDrainTimeout, so this cannot hang shutdown.
	i.wg.Wait()

	sweepCtx, cancelSweep := context.WithTimeout(context.Background(), sweepPersistenceTimeout)
	defer cancelSweep()
	var sweepErr error
	if i.leaseRevision != 0 {
		sweepErr = sweepAbandonedExecutionsFenced(sweepCtx, i.store, shared.ID(i.ID), stoppedBeforeFinished(i.ID), i.ownerID, i.leaseRevision)
	} else {
		sweepErr = sweepAbandonedExecutions(sweepCtx, i.store, shared.ID(i.ID), stoppedBeforeFinished(i.ID))
	}
	if errors.Is(sweepErr, storage.ErrOwnerConflict) {
		// A failed shutdown write is authoritative evidence that this runtime's
		// fencing epoch is stale. Preserve the failure locally and notify the
		// manager before cleanup completes so sibling instances are stopped.
		failed = true
		i.mu.Lock()
		i.status = StatusFailed
		if i.failureErr == nil {
			i.failureErr = sweepErr
		}
		i.mu.Unlock()
		if i.onOwnerConflict != nil {
			i.onOwnerConflict(sweepErr)
		}
	}

	// Release executor-backed resources (wasm runtimes) now that no execution
	// can be in flight.
	if i.registry != nil {
		if err := i.registry.Close(); err != nil {
			slog.Warn("close executors", slog.String("instance", i.ID), slog.String("error", err.Error()))
		}
	}

	if i.bus != nil {
		i.bus.Close()
	}

	i.mu.Lock()
	if failed {
		i.status = StatusFailed
	} else {
		i.status = StatusStopped
	}
	i.mu.Unlock()

	// Persist failure only after cleanup has completed. Keep stopDone open until
	// the callback finishes so concurrent Stop callers observe the same result.
	if failed && i.onFailure != nil {
		if err := i.onFailure(i); err != nil {
			sweepErr = errors.Join(sweepErr, fmt.Errorf("persist failed instance metadata: %w", err))
		}
	}

	i.mu.Lock()
	i.stopErr = sweepErr
	close(i.stopDone)
	i.mu.Unlock()
	return sweepErr
}

func (i *Instance) Status() Status {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.status
}

func (i *Instance) Store() contracts.ExecutionRepository {
	return i.store
}

func (i *Instance) Bus() *event.Bus {
	return i.bus
}

func (i *Instance) EventStore() *event.Store {
	return i.eventStore
}

func (i *Instance) Execute(ctx context.Context, input map[string]any) (*execution.Execution, error) {
	if i.readOnly {
		return nil, storage.ErrOwnerConflict
	}
	i.admissionMu.RLock()
	admissionLocked := true
	defer func() {
		if admissionLocked {
			i.admissionMu.RUnlock()
		}
	}()
	if i.Status() != StatusRunning {
		return nil, fmt.Errorf("instance %s is not running", i.ID)
	}
	// Canonical casing is snake_case; normalize camelCase --params (e.g. from
	// a TypeScript-authored assembly) once so every expression resolves.
	input = data.SnakeMap(input)

	exec, err := execution.NewExecution(i.Blueprint, shared.NewID("request_"), shared.ID(i.ID), i.Key.AssemblyID, i.Key.Version, i.Key.Hash, i.Key.Env)
	if err != nil {
		return nil, err
	}
	// The start event is not durable, so record the input on the pending
	// execution before it is persisted. Recovery starts a pending execution from
	// this snapshot rather than losing the input that only existed in the event.
	exec.SeedInitialParams(input)
	// The maximum-lifetime deadline is an operator policy, stamped before the
	// first persist so it survives recovery with its original value. Zero means
	// the deployment disabled the limit.
	if i.executionPolicy.MaxLifetime > 0 {
		deadline := time.Now().UTC().Add(i.executionPolicy.MaxLifetime)
		exec.SetExecutionDeadline(&deadline)
	}
	var addErr error
	if i.leaseRevision != 0 {
		fenced, ok := i.store.(interface {
			AddFenced(context.Context, *execution.Execution, string, uint64) error
		})
		if !ok {
			addErr = fmt.Errorf("execution repository does not support fenced admission")
		} else {
			addErr = fenced.AddFenced(ctx, exec, i.ownerID, i.leaseRevision)
		}
	} else {
		addErr = i.store.Add(ctx, exec)
	}
	if addErr != nil {
		if errors.Is(addErr, storage.ErrOwnerConflict) {
			i.admissionMu.RUnlock()
			admissionLocked = false
			i.fail(fmt.Errorf("execution admission lost instance ownership: %w", addErr))
		}
		return nil, addErr
	}

	if err := i.bus.Publish(
		ctx,
		event.New(
			event.ExecutionStarted,
			exec.ID,
			exec.CorrelationID,
			"",
			event.ExecutionStartedPayload{Params: input},
		),
	); err != nil {
		// Admission is already durable. If the start event cannot be delivered,
		// the pending record would otherwise survive without ever reaching the
		// scheduler. Fail the instance so Stop drains the runtime and terminalizes
		// that abandoned execution through the normal fenced shutdown sweep.
		publishErr := fmt.Errorf("publish execution start: %w", err)
		i.admissionMu.RUnlock()
		admissionLocked = false
		i.fail(publishErr)
		return nil, publishErr
	}

	return exec, nil
}

// RecoverExecution attaches a durable execution to this live instance and asks
// the scheduler to resume it.
//
// The execution arrives without a blueprint because snapshots deliberately do
// not copy the graph. The caller supplies the blueprint recompiled from the
// immutable artifact the execution started with; a detached task receives the
// sub-blueprint for the capability it took over.
//
// pendingInput is used only for a pending detached task, whose input lived in a
// start event that never reached the scheduler. A pending root execution already
// carries its input on the snapshot.
func (i *Instance) RecoverExecution(ctx context.Context, exec *execution.Execution, blueprint *types.ExecutionBlueprint, pendingInput map[string]any) error {
	if i.readOnly {
		return storage.ErrOwnerConflict
	}
	i.admissionMu.RLock()
	admissionLocked := true
	defer func() {
		if admissionLocked {
			i.admissionMu.RUnlock()
		}
	}()
	status := i.Status()
	if status == StatusStopping || status == StatusStopped || status == StatusFailed {
		return fmt.Errorf("instance %s is not running", i.ID)
	}
	if exec == nil {
		return fmt.Errorf("execution is required")
	}
	if blueprint == nil {
		return fmt.Errorf("execution %s has no recovery blueprint", exec.ID)
	}
	if i.scheduler == nil || i.engine == nil {
		return fmt.Errorf("instance %s has no runtime; it cannot recover executions", i.ID)
	}
	if exec.IsTerminal() {
		return nil
	}

	if exec.Status() == execution.StatusPending && len(pendingInput) > 0 {
		exec.SeedInitialParams(pendingInput)
	}
	// A deadline stamped at admission survives in the snapshot. Only executions
	// that predate the policy (or were admitted with the limit disabled) need one
	// here; re-stamping an existing deadline would extend total lifetime on every
	// restart. Set it before Adopt so the deadline index and the live scheduler
	// see the same value. Adopt does not write the snapshot back, so the durable
	// record keeps its original deadline until the next committed transition;
	// Adopt reconciles index entries by execution identity on every restart.
	if exec.ExecutionDeadline() == nil && i.executionPolicy.MaxLifetime > 0 {
		deadline := time.Now().UTC().Add(i.executionPolicy.MaxLifetime)
		exec.SetExecutionDeadline(&deadline)
	}
	exec.AttachBlueprint(blueprint)

	store, ok := i.store.(*execution.ExecutionStore)
	if !ok {
		return fmt.Errorf("instance %s does not use a durable execution store", i.ID)
	}
	var adoptErr error
	if i.leaseRevision != 0 {
		adoptErr = store.AdoptFenced(ctx, exec, i.ownerID, i.leaseRevision)
	} else {
		adoptErr = store.Adopt(ctx, exec)
	}
	if adoptErr != nil {
		if errors.Is(adoptErr, storage.ErrOwnerConflict) {
			i.admissionMu.RUnlock()
			admissionLocked = false
			i.fail(fmt.Errorf("execution recovery lost instance ownership: %w", adoptErr))
		}
		return adoptErr
	}

	if exec.ParentExecutionID != "" {
		i.scopes.BindDetached(exec.ID)
	} else {
		i.scopes.Bind(exec.ID)
	}
	if err := i.scheduler.RecoverExecution(ctx, exec); err != nil {
		if errors.Is(err, storage.ErrOwnerConflict) {
			i.admissionMu.RUnlock()
			admissionLocked = false
			i.fail(fmt.Errorf("execution recovery lost instance ownership: %w", err))
		}
		return err
	}
	return nil
}

// ErrExecutionNotFound reports that no execution carries the requested ID on
// this instance.
var ErrExecutionNotFound = errors.New("execution was not found")

// ErrExecutionNotCancellable reports that an execution cannot be cancelled
// because it has already reached a terminal state. It is deliberately distinct
// from ErrExecutionNotFound: the execution exists and a client can read its
// outcome, it simply cannot be stopped any more.
var ErrExecutionNotCancellable = errors.New("execution already reached a terminal state")

// CancelExecution stops an execution at the caller's request.
//
// Cancellation goes through the scheduler when one exists, because the scheduler
// owns execution scopes: it is the component that bound the scope when the
// execution started, so it is the one that can cancel it and record the
// decision. A restored instance has no scheduler -- and therefore no work to
// stop -- so there the execution's record is simply corrected and persisted.
func (i *Instance) CancelExecution(ctx context.Context, executionID shared.ID, reason error) error {
	if i.readOnly {
		return storage.ErrOwnerConflict
	}
	i.admissionMu.RLock()
	admissionLocked := true
	defer func() {
		if admissionLocked {
			i.admissionMu.RUnlock()
		}
	}()
	exec, err := i.store.Get(ctx, executionID)
	if errors.Is(err, storage.ErrNotFound) {
		return fmt.Errorf("%w: %s", ErrExecutionNotFound, executionID)
	}
	if err != nil {
		return fmt.Errorf("load execution %s: %w", executionID, err)
	}
	// Terminal state is authoritative even when the instance is stopped or
	// restored without a running scheduler. Report the execution outcome before
	// applying the runtime-admission check used for an actual cancellation.
	if exec.IsTerminal() {
		return fmt.Errorf("%w: %s is %s", ErrExecutionNotCancellable, executionID, exec.Status())
	}
	if i.Status() != StatusRunning {
		return fmt.Errorf("instance %s is not running", i.ID)
	}

	if i.scheduler == nil {
		if !exec.MarkCancelled(reason) {
			return fmt.Errorf("%w: %s is %s", ErrExecutionNotCancellable, executionID, exec.Status())
		}
		var persistErr error
		if i.leaseRevision != 0 {
			fenced, ok := i.store.(interface {
				SaveTransition(context.Context, *execution.Execution, []*execution.DispatchIntent, string, uint64) error
			})
			if !ok {
				persistErr = fmt.Errorf("execution repository does not support fenced transitions")
			} else {
				persistErr = fenced.SaveTransition(ctx, exec, nil, i.ownerID, i.leaseRevision)
			}
		} else {
			persistErr = i.store.Save(ctx, exec)
		}
		if persistErr != nil {
			if errors.Is(persistErr, storage.ErrOwnerConflict) {
				i.admissionMu.RUnlock()
				admissionLocked = false
				i.fail(fmt.Errorf("execution cancellation lost instance ownership: %w", persistErr))
			}
			return fmt.Errorf("persist cancelled execution %s: %w", executionID, persistErr)
		}
		return nil
	}

	cancelled, err := i.scheduler.CancelExecution(ctx, executionID, reason)
	if err != nil {
		if errors.Is(err, storage.ErrOwnerConflict) {
			i.admissionMu.RUnlock()
			admissionLocked = false
			i.fail(fmt.Errorf("execution cancellation lost instance ownership: %w", err))
		}
		return err
	}
	if !cancelled {
		return fmt.Errorf("%w: %s", ErrExecutionNotCancellable, executionID)
	}
	return nil
}

func (i *Instance) ListExecutions(ctx context.Context) ([]*execution.Execution, error) {
	return i.store.ListByInstance(ctx, shared.ID(i.ID))
}

func (i *Instance) GetExecution(ctx context.Context, id shared.ID) (*execution.Execution, error) {
	exec, err := i.store.Get(ctx, id)
	if errors.Is(err, storage.ErrNotFound) {
		return nil, fmt.Errorf("%w: %s", ErrExecutionNotFound, id)
	}
	if err != nil {
		return nil, err
	}
	return exec, nil
}

func (i *Instance) ListExecutionEvents(ctx context.Context, executionID shared.ID) ([]event.Event, error) {
	return i.eventStore.List(ctx, executionID)
}

// Events composes persisted history with live bus events for the execution.
func (i *Instance) Events(ctx context.Context, eventID shared.ID, after shared.ID) (<-chan stream.Message, error) {
	return stream.Subscribe(ctx, i.bus, i.eventStore, eventID, after)
}

func (i *Instance) persistEvents(ctx context.Context) {
	sub, err := i.bus.Subscribe(event.All, 256)
	if err != nil {
		i.fail(fmt.Errorf("subscribe event persistence: %w", err))
		return
	}
	defer sub.Close()
	for {
		select {
		case <-ctx.Done():
			return
		case evt, ok := <-sub.Events():
			if !ok {
				return
			}
			persist := func() error {
				if i.leaseRevision != 0 {
					return i.eventStore.SaveFenced(ctx, evt, i.ownerID, i.leaseRevision)
				}
				return i.eventStore.Save(ctx, evt)
			}
			persistErr := persist()
			if errors.Is(persistErr, event.ErrInvalidEvent) {
				i.fail(fmt.Errorf("event %s cannot be persisted: %w", evt.Metadata.EventID, persistErr))
				return
			}
			// A fencing conflict is not a transient storage outage: this
			// instance's ownership epoch has been superseded. Retrying with the
			// same revision can never succeed and would stall shutdown while
			// retaining the event subscription indefinitely.
			if errors.Is(persistErr, storage.ErrOwnerConflict) {
				i.fail(fmt.Errorf("event %s persistence lost execution ownership: %w", evt.Metadata.EventID, persistErr))
				return
			}
			if persistErr == nil {
				continue
			}
			// Retain the current event and apply backpressure until storage
			// recovers. The bus publisher will block on its bounded subscription
			// rather than allowing event history to silently develop a gap.
			persistErr = retryPersistence(ctx, persist)
			if persistErr != nil && ctx.Err() == nil {
				i.fail(fmt.Errorf("persist event %s: %w", evt.Metadata.EventID, persistErr))
				return
			}
		}
	}
}
