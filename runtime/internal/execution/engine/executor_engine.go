package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"sync"

	exec "github.com/xiron-runtime/xiron/runtime/internal/execution"
	"github.com/xiron-runtime/xiron/shared/types/core"

	"github.com/xiron-runtime/xiron/runtime/internal/contracts"
	"github.com/xiron-runtime/xiron/runtime/internal/data"
	"github.com/xiron-runtime/xiron/runtime/internal/event"
	"github.com/xiron-runtime/xiron/runtime/internal/resolver"
	"github.com/xiron-runtime/xiron/runtime/internal/storage"
)

// DefaultDetachedDrainTimeout bounds how long Xiron Engine keeps running detached
// work after its caller has gone away. Detached work is outlived by design, but
// an unbounded drain would let shutdown never finish, so the budget is a policy
// with a default rather than an author's per-capability setting.
const DefaultDetachedDrainTimeout = 30 * time.Second

// DefaultDispatchLease is how long an engine's claim on a dispatch intent lasts
// before another worker may take the work over. It is added to the capability's
// own timeout so a claim outlives the invocation it guards; a capability with no
// declared timeout relies on the base lease alone. The engine renews the claim
// while the invocation is active and cancels the invocation if ownership cannot
// be confirmed before the lease's safety window closes.
const DefaultDispatchLease = 30 * time.Second

// dispatchCompleteTimeout bounds the bookkeeping call that releases an intent
// after a capability finishes. It is short because completion is a single small
// write, and it is deliberately detached from the invocation context so a
// cancellation does not leave a claim behind.
const dispatchCompleteTimeout = 5 * time.Second

// errDispatchLeaseUnconfirmed marks an invocation whose durable claim could no longer be renewed.
// Its result must not be committed: a replacement worker may already own the intent.
var errDispatchLeaseUnconfirmed = errors.New("dispatch lease ownership could not be confirmed")

type ExecutorEngine struct {
	bus           contracts.EventBus
	registry      contracts.ExecutorRegistry
	executions    contracts.ExecutionRepository
	scopes        *exec.ScopeRegistry
	committer     contracts.TransitionCommitter
	waitLifecycle WaitLifecycle
	ready         event.Subscription
	semaphore     chan struct{}

	// owner identifies this engine when it claims dispatch intents. It is stable
	// for the engine's lifetime so a worker cannot release or complete a claim
	// another engine owns.
	owner string

	// ownerRevision is the stable store fencing epoch for durable dispatch.
	ownerRevision uint64

	// detachedDrainTimeout is how much of it a detached task may spend running
	// after the instance stops accepting new work.
	detachedDrainTimeout time.Duration
	dispatchLease        time.Duration
	onOwnerConflict     func(error)
}

// Option configures a ExecutorEngine at construction time.
type Option func(*ExecutorEngine)

// WithTransitionCommitter makes the engine claim dispatch intents before
// invoking a capability, so the same ready work is not executed twice. It is
// supplied only in durable mode; without it the engine invokes whatever
// CapabilityReady event it observes, exactly as before.
func WithTransitionCommitter(committer contracts.TransitionCommitter) Option {
	return func(e *ExecutorEngine) {
		e.committer = committer
	}
}

// WithOwner sets the engine's execution-owner identity. Dispatch-intent claims
// are fenced against the store's owner lease using this identity, so it must
// match the lease holder. When unset (non-durable or test use), the engine
// generates a private identity.
func WithOwner(id string) Option {
	return func(e *ExecutorEngine) {
		e.owner = id
	}
}

// WithLeaseRevision binds durable dispatch mutations to the manager's fencing
// epoch, which remains stable across lease renewals.
func WithDispatchLease(lease time.Duration) Option {
	return func(e *ExecutorEngine) {
		if lease > 0 {
			e.dispatchLease = lease
		}
	}
}

// WithOwnerConflictHandler reports authoritative store fencing failures to the owning runtime.
// The handler must be safe to call from an executor goroutine.
func WithOwnerConflictHandler(handler func(error)) Option {
	return func(e *ExecutorEngine) { e.onOwnerConflict = handler }
}

func WithLeaseRevision(revision uint64) Option {
	return func(e *ExecutorEngine) {
		e.ownerRevision = revision
	}
}

func NewExecutorEngine(bus contracts.EventBus, registry contracts.ExecutorRegistry, executions contracts.ExecutionRepository, scopes *exec.ScopeRegistry, maxConcurrency int, detachedDrainTimeout time.Duration, opts ...Option) (*ExecutorEngine, error) {
	if maxConcurrency <= 0 {
		maxConcurrency = 8
	}
	if detachedDrainTimeout <= 0 {
		detachedDrainTimeout = DefaultDetachedDrainTimeout
	}
	if scopes == nil {
		return nil, fmt.Errorf("execution scope registry is required")
	}
	e := &ExecutorEngine{}
	for _, opt := range opts {
		if opt != nil {
			opt(e)
		}
	}
	if e.owner == "" {
		// Non-durable or test use: a private identity is sufficient because no
		// dispatch-intent claim fences against the store lease.
		e.owner = string(core.NewID("engine_"))
	}
	ready, err := bus.Subscribe(event.CapabilityReady, maxConcurrency*4)
	if err != nil {
		return nil, err
	}
	e.bus = bus
	e.registry = registry
	e.executions = executions
	e.scopes = scopes
	e.ready = ready
	e.semaphore = make(chan struct{}, maxConcurrency)
	e.detachedDrainTimeout = detachedDrainTimeout
	if e.dispatchLease <= 0 {
		e.dispatchLease = DefaultDispatchLease
	}
	return e, nil
}

func (e *ExecutorEngine) notifyOwnerConflict(err error) {
	if errors.Is(err, storage.ErrOwnerConflict) && e.onOwnerConflict != nil {
		e.onOwnerConflict(err)
	}
}

func (e *ExecutorEngine) Run(ctx context.Context) error {
	var workers sync.WaitGroup
	defer func() {
		workers.Wait()
		_ = e.ready.Close()
	}()
	for {
		select {
		case <-ctx.Done():
			return nil
		case received, open := <-e.ready.Events():
			if !open {
				return nil
			}
			select {
			case e.semaphore <- struct{}{}:
			case <-ctx.Done():
				return nil
			}
			workers.Add(1)
			go func(received event.Event) {
				defer workers.Done()
				defer func() { <-e.semaphore }()
				e.executeCapability(ctx, received)
			}(received)
		}
	}
}

func (e *ExecutorEngine) executeCapability(ctx context.Context, received event.Event) {
	execution, err := e.executions.Get(ctx, received.Metadata.ExecutionID)
	if errors.Is(err, storage.ErrNotFound) {
		return
	}
	if err != nil {
		e.notifyOwnerConflict(err)
		slog.Error("load execution for capability",
			slog.String("execution_id", string(received.Metadata.ExecutionID)),
			slog.String("capability_id", string(received.Metadata.CapabilityID)),
			slog.String("error", err.Error()),
		)
		return
	}
	if execution.IsTerminal() {
		return
	}
	capabilityID := received.Metadata.CapabilityID
	node, exists := execution.Blueprint.Nodes[capabilityID]
	if !exists {
		e.publishFailure(ctx, execution, capabilityID, fmt.Errorf("capability %s does not exist in the blueprint", capabilityID))
		return
	}

	// The invocation runs under its execution's own scope rather than the
	// instance context, so cancelling one execution aborts exactly its
	// capabilities and leaves every other execution running.
	invocationCtx, release := e.invocationContext(ctx, execution)
	defer release()

	input := execution.Params(capabilityID)
	policy, err := newInvocation(node.Capability.RuntimeConfig)
	if err != nil {
		e.publishFailure(ctx, execution, capabilityID, err)
		return
	}

	// In durable mode the ready capability is represented by a persisted
	// dispatch intent. Claiming it is what makes duplicate CapabilityReady
	// deliveries idempotent: only the worker that wins the claim invokes the
	// capability, and a duplicate that loses the claim does nothing. The claim
	// is released once this worker is done with the capability, whether it ran
	// it, detached it, or failed to prepare it.
	claimCtx, releaseClaim, claimed, err := e.claimDispatch(invocationCtx, execution, capabilityID, policy)
	if err != nil {
		e.publishFailure(ctx, execution, capabilityID, err)
		return
	}
	if !claimed {
		return
	}
	defer releaseClaim()
	invocationCtx = claimCtx

	if policy.Detached() {
		e.detachCapability(invocationCtx, execution, capabilityID)
		return
	}

	resolvedConfig, err := node.Configurations.Resolve(invocationCtx, resolver.CapabilityEnvironment{
		// The `params` variable always exposes the canonical snake_case keys,
		// whether the capability's input reached it through authored camelCase
		// assembly params or through structured mapping targets. A single
		// spelling keeps configuration templates and binding expressions
		// consistent, which is what P0-23 demanded.
		Params: data.SnakeMap(input),
		Execution: map[string]any{
			"id": string(execution.ID), "correlation_id": string(execution.CorrelationID),
			"params": data.SnakeMap(execution.InitialParams()),
			"blueprint": map[string]any{
				"id": string(execution.Blueprint.Metadata.ID), "name": execution.Blueprint.Metadata.Name,
				"version": execution.Blueprint.Metadata.Version,
			},
		},
		Capability: map[string]any{
			"id": string(node.Capability.Metadata.ID), "name": node.Capability.Metadata.Name,
			"type": string(node.Capability.Type), "version": node.Capability.Metadata.Version,
		},
	})
	if err != nil {
		e.publishClaimFailure(ctx, invocationCtx, execution, capabilityID, fmt.Errorf("resolve configurations for capability %s: %w", capabilityID, err))
		return
	}

	if err := execution.RunTransition(func() error {
		// Confirm only after acquiring the execution transition guard. A worker
		// may wait behind another state transition long enough to lose its
		// dispatch lease; confirming before the guard would authorize stale work.
		if err := confirmDispatchOwnership(invocationCtx); err != nil {
			return err
		}
		before := execution.Snapshot()
		if err := execution.MarkCapabilityRunning(capabilityID); err != nil {
			return err
		}
		if err := e.commitClaimedTransition(invocationCtx, execution); err != nil {
			execution.Restore(before)
			return err
		}
		return nil
	}); err != nil {
		e.publishClaimFailure(ctx, invocationCtx, execution, capabilityID, err)
		return
	}
	if err := e.bus.Publish(invocationCtx, event.New(event.CapabilityStarted, execution.ID, execution.CorrelationID, capabilityID, event.CapabilityStartedPayload{})); err != nil {
		e.publishClaimFailure(ctx, invocationCtx, execution, capabilityID, err)
		return
	}
	cr, err := e.registry.Resolve(node.Capability.Type)
	if err != nil {
		e.publishClaimFailure(ctx, invocationCtx, execution, capabilityID, err)
		return
	}

	// Read the durable resume descriptor before invoking the capability. It is
	// part of the resumed invocation's identity, not a property of the wait that
	// may be entered again by the outcome of this same call.
	resume := execution.CapabilityState(capabilityID).Resume

	// Snapshot the dispatch generation once. A peer resolving a wait can rotate
	// the execution's attempt ID while policy.run retries inline; re-reading it
	// inside the attempt would change an in-flight invocation's wire identity.
	attemptID, logicalOperationID := execution.AttemptIdentity()

	// A suspend is an outcome rather than an error, so retry treats it as a
	// success. Remember the last successful outcome's suspend so the engine can
	// either enter the wait or fail closed: completing with the empty result
	// would report a suspend as a success.
	var suspend *contracts.CapabilitySuspend
	output, err := policy.run(invocationCtx, capabilityID,
		func(attemptCtx context.Context) (map[string]any, error) {
			outcome, err := cr.Execute(attemptCtx, contracts.ExecutionContext{
				ExecutionID: execution.ID, CorrelationID: execution.CorrelationID,
				AttemptID: attemptID, LogicalOperationID: logicalOperationID,
				Capability: node.Capability, Params: input, CapabilityConfigurations: resolvedConfig,
				Resume: resume,
				// The runtime configuration comes from the capability's runtime
				// declaration, never from its input. The planner resolved defaults onto
				// the plan, so this is always complete.
				RuntimeConfig: node.Capability.RuntimeConfig,
				Logger:        newExecLogger(e.bus, execution.ID, execution.CorrelationID, capabilityID),
			})
			if err != nil {
				return nil, err
			}
			suspend = outcome.Suspend
			return outcome.Result, nil
		},
		func(retry retryNotice) error {
			// The retry is announced before the lifecycle commits anything, in
			// both modes. The intent is progress, not a new execution.
			_ = e.bus.Publish(invocationCtx, event.New(event.CapabilityRetry, execution.ID, execution.CorrelationID, capabilityID, event.CapabilityRetryPayload{
				Attempt: retry.attempt, NextAttempt: retry.nextAttempt,
				Delay: retry.delay.String(), Message: retry.err.Error(),
			}))
			if e.waitLifecycle == nil {
				// Non-durable mode keeps the inline backoff in invocation.run.
				return nil
			}
			nextAttemptAt := time.Now().UTC().Add(retry.delay)
			if err := e.waitLifecycle.BeginRetryWait(invocationCtx, execution.ID, capabilityID, nextAttemptAt); err != nil {
				return fmt.Errorf("begin retry wait for capability %s: %w", capabilityID, err)
			}
			return errRetryDeferred
		})
	// A runtime is allowed to return after cancellation (for example, when it
	// cannot interrupt an external operation). Never let that late outcome
	// mutate the execution after the dispatch claim has been lost.
	if errors.Is(context.Cause(invocationCtx), errDispatchLeaseUnconfirmed) {
		return
	}
	if err != nil {
		// A deferred retry is not an outcome: its worker and dispatch claim are
		// released by the surrounding defers, and no terminal event is emitted.
		if errors.Is(err, errRetryDeferred) {
			return
		}
		// This is the one place a capability can stop without an outcome of its
		// own, because the execution's scope may be cancelled underneath it.
		// publishStopped decides whether that is a failure or a consequence of
		// someone else's decision; a timeout Xiron Engine imposed is still a failure.
		e.publishStopped(ctx, invocationCtx, execution, capabilityID, err)
		return
	}
	if suspend != nil {
		if e.waitLifecycle == nil {
			e.publishClaimFailure(ctx, invocationCtx, execution, capabilityID, ErrSuspendLifecycleUnavailable)
			return
		}
		spec, err := waitSpecFromSuspend(suspend)
		if err != nil {
			e.publishClaimFailure(ctx, invocationCtx, execution, capabilityID, err)
			return
		}
		// EnterWait uses the engine's context, not the attempt context: the
		// wait must survive an attempt whose deadline or cancellation ended.
		if err := e.waitLifecycle.EnterWait(invocationCtx, execution.ID, capabilityID, spec); err != nil {
			e.publishClaimFailure(ctx, invocationCtx, execution, capabilityID, err)
			return
		}
		// Entering a wait is not a completion and produces no new event.
		return
	}
	if output == nil {
		output = map[string]any{}
	}
	if err := execution.RunTransition(func() error {
		// As with the running transition, ownership must be checked after
		// acquiring the guard so a queued completion cannot use an old renewal.
		if err := confirmDispatchOwnership(invocationCtx); err != nil {
			return err
		}
		before := execution.Snapshot()
		if err := execution.MarkCapabilityCompleted(capabilityID, output); err != nil {
			return err
		}
		if err := e.commitClaimedTransition(invocationCtx, execution); err != nil {
			execution.Restore(before)
			return err
		}
		return nil
	}); err != nil {
		e.publishClaimFailure(ctx, invocationCtx, execution, capabilityID, err)
		return
	}
	_ = e.bus.Publish(invocationCtx, event.New(event.CapabilityCompleted, execution.ID, execution.CorrelationID, capabilityID, event.CapabilityCompletedPayload{Result: output}))
}

// commitClaimedTransition makes durable lifecycle state visible only after the
// store atomically verifies runtime-owner fencing and the exact capability claim.
func (e *ExecutorEngine) commitClaimedTransition(ctx context.Context, execution *exec.Execution) error {
	if e.committer == nil {
		return nil
	}
	identity, ok := exec.DispatchClaimFromContext(ctx)
	if !ok {
		return fmt.Errorf("durable execution transition has no dispatch claim identity")
	}
	committer, ok := e.committer.(contracts.ClaimedTransitionCommitter)
	if !ok {
		return fmt.Errorf("durable dispatch committer does not support atomic claimed transitions")
	}
	return committer.SaveClaimedTransition(ctx, execution, identity.CapabilityID, identity.AttemptID, identity.ClaimOwner, identity.RuntimeOwner, identity.OwnerRevision)
}

// confirmDispatchOwnership delegates to the execution domain so scheduler-owned
// wait transitions can perform the same check while holding their transition guard.
func confirmDispatchOwnership(ctx context.Context) error {
	return exec.ConfirmDispatchOwnership(ctx)
}

// publishClaimFailure prevents a worker whose durable dispatch lease was lost
// from recording a failure after ownership has moved to another worker. The
// outer engine context is retained for event delivery when the claim is valid.
func (e *ExecutorEngine) publishClaimFailure(ctx, claimCtx context.Context, execution *exec.Execution, capabilityID core.ID, err error) {
	e.notifyOwnerConflict(err)
	if errors.Is(context.Cause(claimCtx), errDispatchLeaseUnconfirmed) {
		return
	}
	e.publishFailure(ctx, execution, capabilityID, err)
}

// claimDispatch takes ownership of the persisted dispatch intent for one ready
// capability and returns the function that releases it once this worker is done.
//
// The intent's identity is derived from the execution, the capability, and the
// execution's attempt ID, so replaying the same readiness maps to the same
// intent rather than a second one. The lease is the base lease plus the
// capability's own timeout, so a claim outlives the invocation it guards.
//
// It reports claimed=false when the intent is missing, unready, or already held
// under a live lease; the caller must then do nothing, because another worker
// owns the work. Without a committer it reports claimed=true and a no-op
// release, which is how the non-durable modes keep their existing behavior.
func (e *ExecutorEngine) claimDispatch(ctx context.Context, execution *exec.Execution, capabilityID core.ID, policy invocation) (context.Context, func(), bool, error) {
	if e.committer == nil {
		return ctx, func() {}, true, nil
	}

	// Durable claims must remain owned for the full invocation. A committer
	// that can claim but cannot renew would silently let long-running work lose
	// its lease and execute concurrently with a replacement worker. Validate
	// the appropriate renewal contract before acquiring the claim.
	if e.ownerRevision != 0 {
		if _, ok := e.committer.(contracts.FencedDispatchLeaseRenewer); !ok {
			return nil, nil, false, fmt.Errorf("durable dispatch committer does not support fenced lease renewal")
		}
	} else if _, ok := e.committer.(contracts.DispatchLeaseRenewer); !ok {
		return nil, nil, false, fmt.Errorf("durable dispatch committer does not support lease renewal")
	}
	attemptID, _ := execution.AttemptIdentity()
	intent := exec.NewDispatchIntent(execution.ID, capabilityID, attemptID)
	// Every claim gets a distinct token. The runtime owner remains the fencing
	// identity, while the claim token prevents a late completion from an older
	// worker deleting a newer claim created by the same engine.
	claimOwner := e.owner + "/" + string(core.NewID("claim_"))
	lease := e.dispatchLease
	if policy.timeout > 0 {
		lease += policy.timeout
	}
	var won bool
	var claimErr error
	if e.ownerRevision != 0 {
		fenced, ok := e.committer.(contracts.FencedDispatchCommitter)
		if !ok {
			return nil, nil, false, fmt.Errorf("durable dispatch committer does not support atomic owner fencing")
		}
		_, won, claimErr = fenced.ClaimDispatchIntentFenced(ctx, intent, claimOwner, lease, e.owner, e.ownerRevision)
	} else {
		if err := e.committer.ClaimFencingByOwner(ctx, e.owner); err != nil {
			e.notifyOwnerConflict(err)
			return nil, nil, false, fmt.Errorf("claim dispatch intent for capability %s: %w", capabilityID, err)
		}
		_, won, claimErr = e.committer.ClaimDispatchIntent(ctx, intent, claimOwner, lease)
	}
	if claimErr != nil {
		e.notifyOwnerConflict(claimErr)
		return nil, nil, false, fmt.Errorf("claim dispatch intent for capability %s: %w", capabilityID, claimErr)
	}
	if !won {
		return ctx, func() {}, false, nil
	}

	claimCtx, cancelClaim := context.WithCancelCause(ctx)
	stopRenewal, renewalDone := make(chan struct{}), make(chan struct{})
	renewer, canRenew := e.committer.(contracts.DispatchLeaseRenewer)
	fencedRenewer, canRenewFenced := e.committer.(contracts.FencedDispatchLeaseRenewer)
	interval := lease / 3
	if interval <= 0 {
		interval = time.Millisecond
	}
	renew := func(renewCtx context.Context) error {
		if e.ownerRevision != 0 {
			return fencedRenewer.RenewDispatchIntentFenced(renewCtx, execution.ID, capabilityID, attemptID, claimOwner, lease, e.owner, e.ownerRevision)
		}
		return renewer.RenewDispatchIntent(renewCtx, execution.ID, capabilityID, attemptID, claimOwner, lease)
	}
	claimCtx = exec.WithDispatchClaimIdentity(claimCtx, exec.DispatchClaimIdentity{
		ExecutionID: execution.ID, CapabilityID: capabilityID, AttemptID: attemptID,
		ClaimOwner: claimOwner, RuntimeOwner: e.owner, OwnerRevision: e.ownerRevision,
	})
	claimCtx = exec.WithDispatchOwnershipConfirmation(claimCtx, func(confirmCtx context.Context) error {
		if err := renewDispatchLease(confirmCtx, interval, renew); err != nil {
			e.notifyOwnerConflict(err)
			cause := errors.Join(errDispatchLeaseUnconfirmed, err)
			cancelClaim(cause)
			return cause
		}
		return nil
	})
	if (e.ownerRevision == 0 && canRenew) || (e.ownerRevision != 0 && canRenewFenced) {
		go func() {
			defer close(renewalDone)
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-stopRenewal:
					return
				case <-claimCtx.Done():
					return
				case <-ticker.C:
					if err := renewDispatchLease(claimCtx, interval, renew); err != nil {
						e.notifyOwnerConflict(err)
						slog.Error("renew dispatch intent lease",
							slog.String("execution_id", string(execution.ID)),
							slog.String("capability_id", string(capabilityID)),
							slog.String("error", err.Error()),
						)
						cancelClaim(errors.Join(errDispatchLeaseUnconfirmed, err))
						return
					}
				}
			}
		}()
	} else {
		close(renewalDone)
	}

	return claimCtx, func() {
		close(stopRenewal)
		<-renewalDone
		cancelClaim(nil)
		completeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dispatchCompleteTimeout)
		defer cancel()
		var completeErr error
		if e.ownerRevision != 0 {
			fenced := e.committer.(contracts.FencedDispatchCommitter)
			completeErr = fenced.CompleteDispatchIntentFenced(completeCtx, execution.ID, capabilityID, attemptID, claimOwner, e.owner, e.ownerRevision)
		} else {
			completeErr = e.committer.CompleteDispatchIntent(completeCtx, execution.ID, capabilityID, attemptID, claimOwner)
		}
		e.notifyOwnerConflict(completeErr)
		if completeErr != nil {
			slog.Error("complete dispatch intent",
				slog.String("execution_id", string(execution.ID)),
				slog.String("capability_id", string(capabilityID)),
				slog.String("error", completeErr.Error()),
			)
		}
	}, true, nil
}

// renewDispatchLease retries bounded transient storage failures while the
// current lease still has a safety window. Ownership loss and runtime fencing
// failures are terminal: retrying those could let a stale worker continue.
func renewDispatchLease(ctx context.Context, interval time.Duration, renew func(context.Context) error) error {
	if interval <= 0 {
		return fmt.Errorf("dispatch lease renewal interval must be positive")
	}
	deadline := time.Now().Add(interval)
	delay := min(interval/10, 100*time.Millisecond)
	if delay <= 0 {
		delay = time.Millisecond
	}
	var lastErr error
	for attempt := 0; attempt <= 5; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		renewCtx, cancel := context.WithTimeout(ctx, min(interval, 5*time.Second))
		err := renew(renewCtx)
		cancel()
		if err == nil {
			return nil
		}
		if errors.Is(err, exec.ErrDispatchIntentLeaseLost) || errors.Is(err, storage.ErrOwnerConflict) {
			return err
		}
		lastErr = err
		if attempt == 5 {
			break
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		timer := time.NewTimer(min(delay, remaining))
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, 100*time.Millisecond)
	}
	return fmt.Errorf("dispatch lease renewal retries exhausted: %w", lastErr)
}

// detachCapability announces that a capability's work is handed off to a separate
// execution instead of being run here.
//
// The engine decides only this: that the capability leaves this execution's scope
// and that a boundary was crossed. Creating the task that takes the work over
// belongs to the scheduler, because only it can make that task durable before the
// caller is allowed to treat the handoff as acknowledged.
//
// The capability is deliberately left ready rather than marked detached here.
// Marking it is the scheduler's final step, taken after the task is persisted, so
// the parent never reports a boundary it has not yet recorded anywhere. That
// ordering also means a capability cannot be detached twice.
func (e *ExecutorEngine) detachCapability(ctx context.Context, execution *exec.Execution, capabilityID core.ID) {
	_ = e.bus.Publish(ctx, event.New(event.CapabilityDetached, execution.ID, execution.CorrelationID, capabilityID, event.CapabilityDetachedPayload{}))
}

// invocationContext returns the context a capability must run under, together
// with the function that releases whatever that context had to allocate.
//
// An ordinary execution runs under its own scope, which the scheduler derived
// from the instance context. Cancelling that execution aborts exactly its own
// capabilities and leaves every other execution alone; stopping the instance
// still aborts everything.
//
// A detached task is the exception, because detach exists so work can outlive
// the execution that started it -- including outliving the instance shutting
// down. Its context is therefore detached from the instance and bounded by the
// drain timeout instead. What it must still honour is its own execution's
// cancellation, or a detached task would be work nobody is able to stop; so the
// drain context is wired to the task's scope rather than to the instance.
func (e *ExecutorEngine) invocationContext(ctx context.Context, execution *exec.Execution) (context.Context, func()) {
	scope, scoped := e.scopes.Context(execution.ID)

	if execution.ParentExecutionID == "" {
		if scoped {
			return scope, func() {}
		}
		// The execution has no live scope, so there is nothing to cancel it
		// against. Running under the instance context keeps the invocation
		// bounded and stops it on shutdown rather than leaking.
		return ctx, func() {}
	}

	drained, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.detachedDrainTimeout)
	if !scoped {
		return drained, cancel
	}
	stopOnScopeCancel := context.AfterFunc(scope, cancel)
	return drained, func() {
		stopOnScopeCancel()
		cancel()
	}
}

// publishFailure records a capability's failure and announces it.
//
// When the execution has already recorded an outcome for the capability -- it
// completed before a stop arrived, or the execution was cancelled and recorded
// the capability as cancelled -- the failure is neither recorded nor announced,
// because announcing it would overwrite a state the execution genuinely holds.
//
// A capability stopped by a cancellation or by a sibling's failure does not come
// through here; it goes through publishStopped, which tells the two apart.
//
// The event is published on the engine's context rather than the execution's
// scope, because an event about a cancelled execution still has to reach the
// subscribers that are watching for the cancellation to end. Publishing it on
// the cancelled scope would race the cancellation against delivery and could
// drop the terminal event.
func (e *ExecutorEngine) publishFailure(ctx context.Context, execution *exec.Execution, capabilityID core.ID, err error) {
	changed := false
	_ = execution.RunTransition(func() error {
		changed = execution.MarkCapabilityFailed(capabilityID, err)
		return nil
	})
	if !changed {
		return
	}
	_ = e.bus.Publish(ctx, event.New(event.CapabilityFailed, execution.ID, execution.CorrelationID, capabilityID, event.CapabilityFailedPayload{Message: err.Error()}))
}

// publishStopped records a capability that did not reach an outcome, and decides
// whether that outcome was a failure or a cancellation.
//
// This distinction is the difference between reporting a fault and reporting a
// consequence. When an operator cancels an execution, or a sibling capability
// fails, the scheduler releases the execution's scope and every capability still
// running is stopped. Those capabilities did not break -- they were stopped by a
// decision made elsewhere in the execution. Recording them as failures blamed
// working implementations for someone else's stop, and because the event carried
// no distinguishing type, a client could only recover the truth by matching the
// message text.
//
// A capability was stopped exactly when the context it was invoked under was
// cancelled. A deadline that Xiron Engine imposed stays a failure: nobody chose to
// stop that work, it ran out of time, and that is the author's to fix. The
// decision is made here, in one place, rather than at each call site, so every
// path that can end an invocation early is classified the same way.
//
// Both outcomes are published on the engine's context rather than the cancelled
// scope, for the reason given on publishFailure: publishing on a context that is
// already cancelled would race the cancellation against delivery.
func (e *ExecutorEngine) publishStopped(ctx, scopeCtx context.Context, execution *exec.Execution, capabilityID core.ID, err error) {
	e.notifyOwnerConflict(err)
	if scopeCtx.Err() == nil {
		e.publishFailure(ctx, execution, capabilityID, err)
		return
	}
	changed := false
	_ = execution.RunTransition(func() error {
		changed = execution.MarkCapabilityCancelled(capabilityID, err)
		return nil
	})
	if !changed {
		return
	}
	_ = e.bus.Publish(ctx, event.New(event.CapabilityCancelled, execution.ID, execution.CorrelationID, capabilityID, event.CapabilityCancelledPayload{Message: err.Error()}))
}
