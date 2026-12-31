package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/xiron-runtime/xiron/runtime/internal/contracts"
	"github.com/xiron-runtime/xiron/runtime/internal/data"
	"github.com/xiron-runtime/xiron/runtime/internal/event"
	executionmodel "github.com/xiron-runtime/xiron/runtime/internal/execution"
	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	"github.com/xiron-runtime/xiron/shared/types/core"
)

type Scheduler struct {
	bus                 contracts.EventBus
	executions          contracts.ExecutionRepository
	scopes              *executionmodel.ScopeRegistry
	committer           contracts.TransitionCommitter
	waitStore           WaitStore
	pollConfig          TimerPollConfig
	executionStarted    event.Subscription
	capabilityCompleted event.Subscription
	capabilityFailed    event.Subscription
	capabilityDetached  event.Subscription

	// owner identifies this scheduler when it commits transitions. It is
	// stable for the scheduler's lifetime so fencing can reject commits from
	// any other process holding the store's lease.
	owner string

	// leaseRevision is the execution-owner lease revision the scheduler claims
	// when committing transitions. SaveTransition fences against the store's
	// lease using this revision, so it must match the store's current owner
	// lease revision for the commit to pass fencing.
	leaseRevision uint64
}

// Option configures a Scheduler at construction time.
type Option func(*Scheduler)

// WithTransitionCommitter makes the scheduler commit every state transition,
// together with the dispatch intents it produced, before publishing the events
// that announce it. It is supplied only in durable mode; without it the
// scheduler mutates in-memory state and leaves persistence to the instance's
// event-driven persister, exactly as before.
func WithTransitionCommitter(committer contracts.TransitionCommitter) Option {
	return func(s *Scheduler) {
		s.committer = committer
	}
}

// WithWaitStore supplies the durable wait boundary and the due-timer poller
// configuration. It is supplied only in durable mode. Without it, wait
// transitions are refused and the poller is a no-op, so non-durable mode keeps
// its existing event-driven behavior. A zero-valued config receives bounded
// defaults; an invalid config is rejected when the scheduler is built.
func WithWaitStore(store WaitStore, cfg TimerPollConfig) Option {
	return func(s *Scheduler) {
		s.waitStore = store
		s.pollConfig = cfg
	}
}

// WithOwner sets the scheduler's execution-owner identity. Transition commits
// are fenced against the store's owner lease using this identity, so it must
// match the lease holder. When unset (non-durable or test use), the scheduler
// generates a private identity.
func WithOwner(id string) Option {
	return func(s *Scheduler) {
		s.owner = id
	}
}

// WithLeaseRevision sets the execution-owner lease revision the scheduler
// claims when committing transitions. It must match the store's current owner
// lease revision for fencing to pass.
func WithLeaseRevision(revision uint64) Option {
	return func(s *Scheduler) {
		s.leaseRevision = revision
	}
}

// New builds a scheduler that advances executions and owns their cancellable
// scopes. Ownership lives here because advancing an execution and ending it are
// the same responsibility: the scheduler binds a scope when an execution starts,
// releases it when the execution reaches a terminal state, and is what a
// cancellation request goes through.
func New(bus contracts.EventBus, executions contracts.ExecutionRepository, scopes *executionmodel.ScopeRegistry, opts ...Option) (*Scheduler, error) {
	if bus == nil || executions == nil {
		return nil, fmt.Errorf("event bus and execution repository are required")
	}
	if scopes == nil {
		return nil, fmt.Errorf("execution scope registry is required")
	}
	s := &Scheduler{}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if s.waitStore != nil {
		validated, err := s.pollConfig.validated()
		if err != nil {
			return nil, err
		}
		s.pollConfig = validated
	}
	started, err := bus.Subscribe(event.ExecutionStarted, 64)
	if err != nil {
		return nil, err
	}
	completed, err := bus.Subscribe(event.CapabilityCompleted, 64)
	if err != nil {
		_ = started.Close()
		return nil, err
	}
	failed, err := bus.Subscribe(event.CapabilityFailed, 64)
	if err != nil {
		_ = started.Close()
		_ = completed.Close()
		return nil, err
	}
	detached, err := bus.Subscribe(event.CapabilityDetached, 64)
	if err != nil {
		_ = started.Close()
		_ = completed.Close()
		_ = failed.Close()
		return nil, err
	}
	s.bus = bus
	s.executions = executions
	s.scopes = scopes
	if s.owner == "" {
		// Non-durable or test use: a private identity is sufficient because no
		// transition committer fences against the store lease.
		s.owner = string(core.NewID("sched_"))
	}
	s.executionStarted = started
	s.capabilityCompleted = completed
	s.capabilityFailed = failed
	s.capabilityDetached = detached
	return s, nil
}

// commit durably records a transition and its dispatch intents when the
// scheduler owns transition persistence. It is a no-op otherwise, so the
// non-durable paths are unchanged.
func (s *Scheduler) commit(ctx context.Context, execution *executionmodel.Execution, intents []*executionmodel.DispatchIntent) error {
	if s.committer == nil {
		return nil
	}
	return s.committer.SaveTransition(ctx, execution, intents, s.owner, s.leaseRevision)
}

// pendingEvents collects the events a guarded transition must publish after its
// guard is released. Event delivery is the one I/O in these handlers that must
// stay outside the critical section, and collecting instead of publishing inline
// ensures only the driver that committed announces its own transition.
type pendingEvents []event.Event

func (p *pendingEvents) add(evt event.Event) {
	*p = append(*p, evt)
}

func (p *pendingEvents) publish(ctx context.Context, bus contracts.EventBus) error {
	for _, evt := range *p {
		if err := bus.Publish(ctx, evt); err != nil {
			return err
		}
	}
	*p = nil
	return nil
}

// dispatchIntentResetter is the recovery-only half of the transition
// committer: it removes intents a crashed process left behind before recovery
// derives the current set from the recovered state.
type dispatchIntentResetter interface {
	ClearDispatchIntents(ctx context.Context, executionID core.ID) error
}

// RecoverExecution resumes one execution that was interrupted by a previous
// process. The execution must already be attached to the live store with its
// blueprint recompiled from the immutable artifact; this method decides what
// work that state still requires.
//
// A pending execution never reached the scheduler, so its start is replayed as
// an ExecutionStarted event carrying the input recorded on the snapshot. A
// running execution is reconciled: interrupted capabilities are returned to
// ready, stale intents are discarded, the recovered state and its new intents
// are committed together, and only then is the ready work announced. A fully
// waiting execution follows the same reconciliation: elapsed waits resume, and
// a non-due wait is committed as still waiting with no work announced.
//
// Recovery runs before the scheduler and engine start, so publishing here only
// fills their subscriptions; the work is processed as soon as they run.
func (s *Scheduler) RecoverExecution(ctx context.Context, execution *executionmodel.Execution) error {
	if execution == nil {
		return fmt.Errorf("execution is required")
	}

	var events pendingEvents
	err := execution.RunTransition(func() error {
		if execution.IsTerminal() {
			return nil
		}

		if execution.Status() == executionmodel.StatusPending {
			events.add(event.New(
				event.ExecutionStarted,
				execution.ID,
				execution.CorrelationID,
				"",
				event.ExecutionStartedPayload{Params: execution.InitialParams()},
			))
			return nil
		}
		if execution.Status() != executionmodel.StatusRunning && execution.Status() != executionmodel.StatusWaiting {
			return nil
		}

		dispatch := execution.RecoverableDispatch()
		// A healthy wait legitimately has unfinished capabilities, no in-flight
		// work and no immediate dispatch. Only fail when unfinished work is
		// neither running nor legitimately waiting, using the authoritative wait
		// list so a stuck capability is still detected.
		if len(dispatch) == 0 && execution.InFlight() == 0 &&
			execution.UnfinishedCapabilityCount() > 0 &&
			len(execution.WaitingCapabilities()) < execution.UnfinishedCapabilityCount() {
			return s.failExecutionTransition(ctx, execution, fmt.Errorf("execution %s has unfinished capabilities but no recoverable work", execution.ID), &events)
		}
		intents := make([]*executionmodel.DispatchIntent, 0, len(dispatch))
		if s.committer != nil {
			if resetter, ok := s.committer.(dispatchIntentResetter); ok {
				var resetErr error
				if s.leaseRevision != 0 {
					if fenced, ok := s.committer.(interface {
						ClearDispatchIntentsFenced(context.Context, core.ID, string, uint64) error
					}); ok {
						resetErr = fenced.ClearDispatchIntentsFenced(ctx, execution.ID, s.owner, s.leaseRevision)
					} else {
						return fmt.Errorf("durable committer does not support fenced dispatch reset")
					}
				} else {
					resetErr = resetter.ClearDispatchIntents(ctx, execution.ID)
				}
				if resetErr != nil {
					return fmt.Errorf("clear dispatch intents for execution %s: %w", execution.ID, resetErr)
				}
			}
			for _, capabilityID := range dispatch {
				intents = append(intents, executionmodel.NewDispatchIntent(execution.ID, capabilityID, execution.AttemptID))
			}
		}
		if err := s.commit(ctx, execution, intents); err != nil {
			return fmt.Errorf("commit recovered execution %s: %w", execution.ID, err)
		}
		for _, capabilityID := range dispatch {
			events.add(event.New(
				event.CapabilityReady,
				execution.ID,
				execution.CorrelationID,
				capabilityID,
				event.CapabilityReadyPayload{Params: execution.Params(capabilityID)},
			))
		}
		return s.completeIfDrained(ctx, execution, execution.InFlight(), &events)
	})
	if err != nil {
		return err
	}
	return events.publish(ctx, s.bus)
}

func (s *Scheduler) Run(ctx context.Context) error {
	defer s.closeSubscriptions()
	defer s.scopes.ReleaseAll()
	for {
		select {
		case <-ctx.Done():
			return nil
		case received, open := <-s.executionStarted.Events():
			if !open {
				return nil
			}
			if err := s.onExecutionStarted(ctx, received); err != nil {
				if errors.Is(err, storage.ErrOwnerConflict) {
					return err
				}
				if failErr := s.failExecutionGuarded(ctx, received.Metadata.ExecutionID, err); errors.Is(failErr, storage.ErrOwnerConflict) {
					return failErr
				}
			}
		case received, open := <-s.capabilityCompleted.Events():
			if !open {
				return nil
			}
			if err := s.onCapabilityCompleted(ctx, received); err != nil {
				if errors.Is(err, storage.ErrOwnerConflict) {
					return err
				}
				if failErr := s.failExecutionGuarded(ctx, received.Metadata.ExecutionID, err); errors.Is(failErr, storage.ErrOwnerConflict) {
					return failErr
				}
			}
		case received, open := <-s.capabilityFailed.Events():
			if !open {
				return nil
			}
			message, ok := event.Message(received.Payload)
			if !ok {
				message = "capability execution failed"
			}
			if err := s.failExecutionGuarded(ctx, received.Metadata.ExecutionID, errors.New(message)); errors.Is(err, storage.ErrOwnerConflict) {
				return err
			}
		case received, open := <-s.capabilityDetached.Events():
			if !open {
				return nil
			}
			if err := s.onCapabilityDetached(ctx, received); err != nil {
				if errors.Is(err, storage.ErrOwnerConflict) {
					return err
				}
				if failErr := s.failExecutionGuarded(ctx, received.Metadata.ExecutionID, err); errors.Is(failErr, storage.ErrOwnerConflict) {
					return failErr
				}
			}
		}
	}
}

// onCapabilityDetached hands a detached capability's work to a separate
// execution.
//
// The handoff is ordered so that the task exists durably before the caller can
// observe the handoff as accepted: the task is added to the execution repository
// first, then the parent releases the capability and its in-flight slot, and only
// then is the task started. A reader that finds the parent's capability marked
// detached can therefore always find the task that took the work over, even if
// the process stopped immediately afterwards.
//
// The task's input is the detached capability's params, not the root execution's,
// because the task's entry is that one capability rather than the assembly.
func (s *Scheduler) onCapabilityDetached(ctx context.Context, received event.Event) error {
	execution, err := s.executions.Get(ctx, received.Metadata.ExecutionID)
	if errors.Is(err, storage.ErrNotFound) {
		return fmt.Errorf("execution %s was not found", received.Metadata.ExecutionID)
	}
	if err != nil {
		return fmt.Errorf("load execution %s: %w", received.Metadata.ExecutionID, err)
	}
	if execution.IsTerminal() {
		return nil
	}
	capabilityID := received.Metadata.CapabilityID

	scope, exists := execution.Blueprint.Detached[capabilityID]
	if !exists {
		return fmt.Errorf("capability %s is detached but no execution scope was compiled for it", capabilityID)
	}

	task, err := executionmodel.NewDetachedTask(scope, execution.CorrelationID, execution.InstanceID, execution.ID)
	if err != nil {
		return err
	}
	if err := s.executions.Add(ctx, task); err != nil {
		return fmt.Errorf("persist detached task for capability %s: %w", capabilityID, err)
	}

	input := execution.Params(capabilityID)
	var events pendingEvents
	err = execution.RunTransition(func() error {
		if err := execution.MarkCapabilityDetached(capabilityID); err != nil {
			// The task was never started, so leaving it behind would strand
			// work no one will run.
			if deleteErr := s.executions.Delete(ctx, task.ID); deleteErr != nil {
				return errors.Join(err, fmt.Errorf("remove unstarted detached task %s: %w", task.ID, deleteErr))
			}
			return err
		}
		remaining, err := execution.CompleteCurrentAndSchedule(0)
		if err != nil {
			// The parent is corrupt, but the task has not started. Remove it
			// rather than leave an execution no one will ever run.
			if deleteErr := s.executions.Delete(ctx, task.ID); deleteErr != nil {
				return errors.Join(err, fmt.Errorf("remove unstarted detached task %s: %w", task.ID, deleteErr))
			}
			return err
		}

		// Record the parent's detached state durably before the task is
		// announced. The task was already persisted, so a reader that sees the
		// handoff recorded can always find the task that took the work over.
		if err := s.commit(ctx, execution, nil); err != nil {
			return err
		}
		events.add(event.New(event.ExecutionStarted, task.ID, task.CorrelationID, "", event.ExecutionStartedPayload{Params: input}))
		return s.completeIfDrained(ctx, execution, remaining, &events)
	})
	if err != nil {
		return err
	}
	return events.publish(ctx, s.bus)
}

// CancelExecution stops an execution at the operator's request.
//
// The scope is cancelled before the state is recorded, so a capability already
// running is aborted as early as possible rather than after the bookkeeping. The
// execution is then made terminal, which is what actually stops the scheduler
// advancing it: onCapabilityCompleted and onCapabilityDetached both return
// early once an execution is terminal, so no further capability is scheduled and
// no new binding is evaluated.
//
// In durable mode the terminal snapshot and the deletion of every wait timer the
// execution owns are committed as one transaction. A cancelled wait can never
// become due, so its timer must not remain independently claimable as live work;
// making that cleanup an effect of the same transition guarantees there is no
// window where the execution is terminal durably but a timer can still wake it.
// Wait metadata is retained on the capability for diagnostics; only the timers
// are removed.
//
// It reports whether this call cancelled the execution. A false return means the
// execution was already terminal or unknown, and the caller must not claim it
// cancelled something that had already finished.
func (s *Scheduler) CancelExecution(ctx context.Context, executionID core.ID, reason error) (bool, error) {
	execution, err := s.executions.Get(ctx, executionID)
	if errors.Is(err, storage.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("load execution %s: %w", executionID, err)
	}

	// Discover the timer cleanup before mutating anything. If discovery fails,
	// the execution is left untouched rather than terminal in memory with live
	// timers it can no longer use.
	durable := s.waitStore != nil
	var effects executionmodel.WaitEffects
	if durable {
		keys, err := s.waitStore.WaitTimerKeys(ctx, executionID, "")
		if err != nil {
			return false, fmt.Errorf("list wait timers for execution %s: %w", executionID, err)
		}
		for _, key := range keys {
			effects.DeleteTimers = append(effects.DeleteTimers, executionmodel.WaitTimerDelete{Key: key})
		}
	}

	// Stop the work even when the state transition loses the race below: a
	// capability must not keep running just because the execution completed in
	// the same instant the cancellation arrived.
	s.scopes.Cancel(executionID)

	// The terminal mutation and its commit share one guard, so no other driver
	// can commit between them. A terminal transition has already signalled Done;
	// if the commit fails without a peer having won, keep the truthful in-memory
	// outcome rather than restoring a closed completion channel to a live state.
	var cancelled bool
	err = execution.RunTransition(func() error {
		if !execution.MarkCancelled(reason) {
			return nil
		}
		cancelled = true
		s.scopes.Release(executionID)

		// Commit the cancellation before announcing it: a client that observes
		// the terminal event must be able to find the cancellation in durable
		// storage. Timer deletes are intentionally unfenced: cancellation
		// invalidates every timer for the execution, including one a poller
		// currently holds under a lease, and a poller that lost its lease
		// afterwards aborts safely at its fenced commit.
		var commitErr error
		if durable {
			_, commitErr = s.waitStore.SaveWaitTransition(ctx, executionmodel.WaitTransitionRequest{
				Execution:     execution,
				Effects:       effects,
				OwnerID:       s.owner,
				OwnerRevision: s.leaseRevision,
			})
		} else {
			commitErr = s.commit(ctx, execution, nil)
		}
		if commitErr != nil {
			if isDurableRace(commitErr) && s.waitStore != nil {
				if reloadErr := s.reloadInto(ctx, execution); reloadErr != nil {
					return errors.Join(commitErr, reloadErr)
				}
			}
			return fmt.Errorf("persist cancelled execution %s: %w", execution.ID, commitErr)
		}
		return nil
	})
	if err != nil {
		return true, err
	}
	if !cancelled {
		return false, nil
	}
	_ = s.bus.Publish(ctx, event.New(event.ExecutionCancelled, execution.ID, execution.CorrelationID, "", event.ExecutionCancelledPayload{
		Message: reasonMessage(reason),
	}))
	return true, nil
}

// reasonMessage renders a cancellation reason for the event payload, which is
// read by clients that have no access to the Go error.
func reasonMessage(reason error) string {
	if reason == nil {
		return ""
	}
	return reason.Error()
}

func (s *Scheduler) onExecutionStarted(ctx context.Context, received event.Event) error {
	execution, err := s.executions.Get(ctx, received.Metadata.ExecutionID)
	if errors.Is(err, storage.ErrNotFound) {
		return fmt.Errorf("execution %s was not found", received.Metadata.ExecutionID)
	}
	if err != nil {
		return fmt.Errorf("load execution %s: %w", received.Metadata.ExecutionID, err)
	}
	payload, ok := received.Payload.(event.ExecutionStartedPayload)
	if !ok {
		return fmt.Errorf("invalid ExecutionStarted payload")
	}

	type readyCapability struct {
		id    core.ID
		input map[string]any
	}
	// The start mutation, its commit, and the readiness it produces share one
	// guard with the wait drivers. Ready events are queued and published only
	// after the guard is released.
	var events pendingEvents
	err = execution.RunTransition(func() error {
		// Bind before starting, so a capability is never invoked against a context
		// that could not yet be cancelled.
		//
		// A detached task's scope must survive the instance shutting down, because
		// the drain budget in the engine is what bounds its work. Binding it as an
		// ordinary scope would let ReleaseAll cancel the task at the instant
		// shutdown began, which is the outcome detach exists to prevent.
		if execution.ParentExecutionID != "" {
			s.scopes.BindDetached(execution.ID)
		} else {
			s.scopes.Bind(execution.ID)
		}
		entryIDs := execution.Blueprint.EntryCapabilityIDs
		if err := execution.Start(payload.Params, len(entryIDs)); err != nil {
			return err
		}

		// Mark every entry capability ready and build its dispatch intent before
		// publishing anything. In durable mode the whole transition -- the running
		// execution plus the ready work -- is committed in one transaction, so a
		// crash can never leave a ready capability recorded without discoverable
		// work, or discoverable work whose readiness was never recorded.
		ready := make([]readyCapability, 0, len(entryIDs))
		intents := make([]*executionmodel.DispatchIntent, 0, len(entryIDs))
		for _, capabilityID := range entryIDs {
			node := execution.Blueprint.Nodes[capabilityID]
			input := data.CanonicalMap(payload.Params)
			if err := validateInput(node.Capability, input); err != nil {
				return fmt.Errorf("invalid entry params for capability %s: %w", capabilityID, err)
			}
			if err := execution.MarkCapabilityReady(capabilityID, input); err != nil {
				return err
			}
			ready = append(ready, readyCapability{id: capabilityID, input: input})
			if s.committer != nil {
				intents = append(intents, executionmodel.NewDispatchIntent(execution.ID, capabilityID, execution.AttemptID))
			}
		}
		if err := s.commit(ctx, execution, intents); err != nil {
			return err
		}
		for _, target := range ready {
			events.add(event.New(event.CapabilityReady, execution.ID, execution.CorrelationID, target.id, event.CapabilityReadyPayload{Params: target.input}))
		}
		return nil
	})
	if err != nil {
		return err
	}
	return events.publish(ctx, s.bus)
}

func (s *Scheduler) onCapabilityCompleted(ctx context.Context, received event.Event) error {
	execution, err := s.executions.Get(ctx, received.Metadata.ExecutionID)
	if errors.Is(err, storage.ErrNotFound) {
		return fmt.Errorf("execution %s was not found", received.Metadata.ExecutionID)
	}
	if err != nil {
		return fmt.Errorf("load execution %s: %w", received.Metadata.ExecutionID, err)
	}

	type scheduledCapability struct {
		id    core.ID
		input map[string]any
	}
	// The whole read-validate-mutate-commit sequence shares one guard with the
	// wait drivers; readiness events are queued and published after release.
	var events pendingEvents
	err = execution.RunTransition(func() error {
		if execution.IsTerminal() {
			return nil
		}
		node, exists := execution.Blueprint.Nodes[received.Metadata.CapabilityID]
		if !exists {
			return fmt.Errorf("capability %s is not present in the blueprint", received.Metadata.CapabilityID)
		}
		output := execution.Result(received.Metadata.CapabilityID)

		scheduled := make([]scheduledCapability, 0, len(node.Next))
		for _, transition := range node.Next {
			target, exists := execution.Blueprint.Nodes[transition.TargetCapabilityID]
			if !exists {
				return fmt.Errorf("target capability %s is missing", transition.TargetCapabilityID)
			}
			environment := buildTransitionEnvironment(execution, node, output)
			if err := validateTransition(ctx, environment, transition); err != nil {
				return err
			}
			contribution, err := applyTransition(ctx, environment, transition)
			if err != nil {
				return err
			}
			ready, input, err := execution.RecordJoinContribution(transition.TargetCapabilityID, transition.BindingID, contribution)
			if err != nil {
				return err
			}
			if !ready {
				continue
			}
			if err := validateInput(target.Capability, input); err != nil {
				return fmt.Errorf("binding %s produced invalid params for capability %s: %w", transition.BindingID, target.Capability.Metadata.ID, err)
			}
			scheduled = append(scheduled, scheduledCapability{id: target.Capability.Metadata.ID, input: input})
		}

		remaining, err := execution.CompleteCurrentAndSchedule(len(scheduled))
		if err != nil {
			return err
		}

		// Mark the newly ready capabilities and build their intents, then commit
		// the completed capability and the work it produced together. Announcing
		// the ready work is deferred until after the commit.
		intents := make([]*executionmodel.DispatchIntent, 0, len(scheduled))
		for _, target := range scheduled {
			if err := execution.MarkCapabilityReady(target.id, target.input); err != nil {
				return err
			}
			if s.committer != nil {
				intents = append(intents, executionmodel.NewDispatchIntent(execution.ID, target.id, execution.AttemptID))
			}
		}
		if remaining == 0 {
			// The execution drained, so its terminal snapshot is the transition to
			// commit. Committing the intermediate running snapshot first would
			// create a durable state that a restart could observe with no work
			// outstanding and nothing left to advance it.
			return s.completeIfDrained(ctx, execution, remaining, &events)
		}
		if err := s.commit(ctx, execution, intents); err != nil {
			return err
		}
		for _, target := range scheduled {
			events.add(event.New(event.CapabilityReady, execution.ID, execution.CorrelationID, target.id, event.CapabilityReadyPayload{Params: target.input}))
		}
		return nil
	})
	if err != nil {
		return err
	}
	return events.publish(ctx, s.bus)
}

// completeIfDrained finishes an execution whose own work is done. A remaining
// count above zero means capabilities are still scheduled here, so there is
// nothing to do. Detached capabilities are deliberately absent from that count:
// once their work is handed off, the scope that owns it is the task, not this
// execution.
//
// It is guard-oblivious: the caller owns the transition guard. Terminal events
// are appended to events for the caller to publish after that guard is released.
func (s *Scheduler) completeIfDrained(ctx context.Context, execution *executionmodel.Execution, remaining int, events *pendingEvents) error {
	if remaining != 0 || !execution.MarkCompleted() {
		return nil
	}
	s.scopes.Release(execution.ID)

	// Resolve the Assembly result from the blueprint's result contract.
	assemblyResult, err := execution.ResolveAssemblyResult()
	if err != nil {
		return fmt.Errorf("resolve assembly result: %w", err)
	}

	// Commit the completed snapshot before announcing it. If the commit fails
	// the completion exists only in memory, so it is reclassified as failed: a
	// success that was never recorded must not be reported as one.
	if err := s.commit(ctx, execution, nil); err != nil {
		if errors.Is(err, storage.ErrOwnerConflict) {
			return err
		}
		if execution.MarkCommitFailed(err) {
			events.add(event.New(event.ExecutionFailed, execution.ID, execution.CorrelationID, "", event.ExecutionFailedPayload{
				Message: fmt.Sprintf("record execution completion: %v", err),
			}))
		}
		return nil
	}

	events.add(event.New(event.ExecutionCompleted, execution.ID, execution.CorrelationID, "", event.ExecutionCompletedPayload{
		Result: assemblyResult,
	}))
	return nil
}

// failExecutionTransition applies a failure to an execution the caller has
// already loaded and guarded. It is guard-oblivious: it never acquires
// RunTransition, and appends the failure event for the caller to publish after
// releasing its guard.
//
// For fan-in executions, the following failure semantics apply:
//
//   - Required predecessors that permanently fail cause the join to fail fast,
//     which prevents the target from ever running and marks the execution as
//     failed. This is the "one failure fails the execution" behavior.
//
//   - Retryable failures (classified by the engine's retry policy) are still
//     retryable: the capability may be re-attempted, and if it eventually
//     succeeds, its contribution is recorded toward the join as normal.
//
//   - If any required predecessor has permanently failed, the join cannot be
//     satisfied and the execution fails. The execution error contains the first
//     failure reason received.
//
// MarkFailed is called on the execution state; once the execution is terminal,
// further capability completions are ignored (onCapabilityCompleted returns
// early when execution.IsTerminal()).
func (s *Scheduler) failExecutionTransition(ctx context.Context, execution *executionmodel.Execution, reason error, events *pendingEvents) error {
	if !execution.MarkFailed(reason) {
		return nil
	}
	s.scopes.Release(execution.ID)
	// Commit the failure before announcing it. A failure whose durable record
	// could not be written is logged rather than dropped: the in-memory outcome
	// is still the truthful one, and publishing it lets watchers stop waiting.
	if commitErr := s.commit(ctx, execution, nil); commitErr != nil {
		if errors.Is(commitErr, storage.ErrOwnerConflict) {
			return commitErr
		}
		if isDurableRace(commitErr) && s.waitStore != nil {
			// A peer may have committed a newer revision; refresh from durable
			// state instead of leaving this copy behind it.
			if reloadErr := s.reloadInto(ctx, execution); reloadErr != nil {
				slog.Error("reload execution after failed failure transition",
					slog.String("execution_id", string(execution.ID)),
					slog.String("error", reloadErr.Error()),
				)
			}
		}
		slog.Error("persist failed execution transition",
			slog.String("execution_id", string(execution.ID)),
			slog.String("error", commitErr.Error()),
		)
	}
	events.add(event.New(event.ExecutionFailed, execution.ID, execution.CorrelationID, "", event.ExecutionFailedPayload{Message: reason.Error()}))
	return nil
}

// failExecutionGuarded is the top-level entry for a capability failure. It
// loads the shared execution, takes exactly one transition guard, and publishes
// the queued failure only after that guard is released.
func (s *Scheduler) failExecutionGuarded(ctx context.Context, executionID core.ID, reason error) error {
	execution, loadErr := s.executions.Get(ctx, executionID)
	if errors.Is(loadErr, storage.ErrNotFound) {
		return nil
	}
	if loadErr != nil {
		slog.Error("load execution for failure transition",
			slog.String("execution_id", string(executionID)),
			slog.String("error", loadErr.Error()),
		)
		return loadErr
	}
	var events pendingEvents
	if err := execution.RunTransition(func() error {
		return s.failExecutionTransition(ctx, execution, reason, &events)
	}); err != nil {
		if errors.Is(err, storage.ErrOwnerConflict) {
			return err
		}
		slog.Error("run failure transition",
			slog.String("execution_id", string(executionID)),
			slog.String("error", err.Error()),
		)
		return err
	}
	if err := events.publish(ctx, s.bus); err != nil {
		return err
	}
	return nil
}

func (s *Scheduler) closeSubscriptions() {
	_ = s.executionStarted.Close()
	_ = s.capabilityCompleted.Close()
	_ = s.capabilityFailed.Close()
	_ = s.capabilityDetached.Close()
}
