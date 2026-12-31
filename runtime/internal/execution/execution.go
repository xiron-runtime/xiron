package execution

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/data"
	"github.com/xiron-runtime/xiron/runtime/internal/types"
	core "github.com/xiron-runtime/xiron/shared/types/core"
)

type Status string

const (
	StatusPending   Status = "pending"
	StatusRunning   Status = "running"
	StatusCompleted Status = "completed"
	StatusFailed    Status = "failed"
	StatusCancelled Status = "cancelled"
	StatusWaiting   Status = "waiting"
	StatusRetryWait Status = "retry_wait"
)

type CapabilityStatus string

const (
	CapabilityPending   CapabilityStatus = "pending"
	CapabilityReady     CapabilityStatus = "ready"
	CapabilityRunning   CapabilityStatus = "running"
	CapabilityCompleted CapabilityStatus = "completed"
	CapabilityFailed    CapabilityStatus = "failed"
	CapabilityWaiting   CapabilityStatus = "waiting"
	CapabilityRetryWait CapabilityStatus = "retry_wait"

	// CapabilityDetached marks a capability whose work was handed off to a
	// separate execution instead of being run in place. It is terminal for the
	// capability within this execution but not an error: the work continues,
	// tracked under the task created for it.
	CapabilityDetached CapabilityStatus = "detached"

	// CapabilityCancelled marks a capability that was abandoned because its
	// execution was cancelled before the capability reported an outcome. It is
	// terminal for the capability and distinct from CapabilityFailed: nothing
	// about the capability itself went wrong, so reporting it as a failure would
	// attribute a decision to the implementation.
	CapabilityCancelled CapabilityStatus = "cancelled"
)

type CapabilityExecutionState struct {
	Status       CapabilityStatus
	StartedAt    *time.Time
	CompletedAt  *time.Time
	Error        string
	AttemptCount int

	// FailureClassification classifies the nature of a failure for
	// retry policy decisions. Empty when the capability has not failed
	// or when the status is not failed.
	FailureClassification string

	// NextAttemptAt is the earliest time at which a failed capability
	// may be re-attempted. Nil when the capability is not awaiting a retry.
	NextAttemptAt *time.Time

	// WaitUntil is the earliest time at which a waiting capability may be resumed.
	// Nil when the capability is not awaiting a signal/timer/deadline wait.
	WaitUntil *time.Time

	// WaitReason is a human-readable description of why the capability
	// is waiting. Set when entering the waiting state; cleared when the
	// wait is resolved.
	WaitReason string

	// CorrelationKey is a stable identifier for this wait instance.
	// Used for deduplication of signals/timers and for matching a
	// received signal/timer to the original wait request.
	CorrelationKey string

	// WaitType classifies the kind of wait and determines which resume
	// mechanism applies. See WaitType for the recognized values.
	WaitType WaitType

	// ExpectedSignal is the name of the signal this capability is
	// waiting for. Relevant when WaitType is WaitTypeSignal.
	ExpectedSignal string

	// PayloadSchema is a JSON schema that describes the expected
	// signal payload structure. Used for validating signal deliveries.
	PayloadSchema string

	// WaitDeadlinePolicy is the action applied when WaitUntil passes for a
	// wait that is not inherently time-triggered. Empty means the default,
	// WaitDeadlinePolicyFail, preserving the Phase 5 design.
	WaitDeadlinePolicy WaitDeadlinePolicy

	// WaitDeadlineReason records why a wait ended by its deadline. It is
	// retained for diagnostics when the capability fails or the execution is
	// cancelled as a result of deadline expiry.
	WaitDeadlineReason WaitDeadlineReason

	// DeliveredPayload is the payload that resolved the wait. It becomes the
	// capability's resume input when it is dispatched again and is nil until a
	// signal or timer delivery is accepted.
	DeliveredPayload map[string]any

	// Resume records why a resolved wait is dispatching the capability again.
	// It is nil until a wait is resolved and survives snapshots so recovery can
	// rebuild the executor resume request after a restart.
	Resume *CapabilityResume

	// DispatchState tracks whether the capability has been dispatched
	// and prevents duplicate dispatch. Values: "dispatched", "pending".
	DispatchState string

	// Deadline is the execution-level deadline for this capability's
	// attempt. Zero value means no deadline is set.
	Deadline *time.Time
}

type Execution struct {
	ID            core.ID
	CorrelationID core.ID
	InstanceID    core.ID

	// ParentExecutionID links a detached execution to the execution that handed
	// its work off. It is empty for a root execution.
	ParentExecutionID core.ID

	// DetachedCapabilityID names the capability in the parent blueprint whose
	// sub-blueprint this detached task runs. It is empty for a root execution.
	// Recovery uses it to recompile the task's scope from the immutable parent
	// artifact without persisting a second copy of the graph.
	DetachedCapabilityID core.ID

	Blueprint *types.ExecutionBlueprint
	mu        sync.RWMutex
	status    Status
	// initialParams is the input a root execution was invoked with. A detached
	// execution is invoked with one capability's input instead, so it has none.
	initialParams  map[string]any
	params         map[core.ID]map[string]any
	results        map[core.ID]map[string]any
	states         map[core.ID]CapabilityExecutionState
	inFlight       int
	startedAt      *time.Time
	completedAt    *time.Time
	executionError string

	// executionDeadline is the wall-clock deadline derived from the
	// execution's maximum lifetime. It is independent of any capability
	// timeout or wait deadline, is serialized in snapshots from schema v3,
	// and is nil when no maximum lifetime is configured.
	executionDeadline *time.Time

	// done is closed exactly once when the execution reaches a terminal
	// state; Wait and Done poll it. It is a runtime-only device and is not
	// serialized in snapshots.
	done chan struct{}

	// revision is the durable compare-and-swap version of this execution. It is
	// serialized in snapshots and incremented only after a successful save.
	revision uint64

	// transitionMu serializes composite state transitions on this Execution
	// value through RunTransition. saveMu is the narrower commit lock and is
	// taken only by store methods; it cannot serialize the read-validate-mutate
	// window that precedes a commit. Lock order is transitionMu -> saveMu -> mu.
	transitionMu sync.Mutex

	// saveMu serializes saves of this Execution value. Writers sharing the value
	// are additionally serialized by RunTransition, so they cannot produce a
	// false conflict; the revision compare-and-swap is the cross-value backstop
	// that rejects a distinct copy with an older revision (storage.ErrConflict).
	saveMu sync.Mutex

	// joinState tracks completion of predecessor bindings for join targets.
	// Each key is a target capability ID; the value records which predecessor
	// bindings have completed and what inputs they contributed.
	joinState map[core.ID]*joinStateInfo

	// Assembly identity: the instance key that created this execution.
	// Populated when the execution is created from an Instance; used by
	// durable execution recovery (Phase 4) to resume against the correct
	// immutable assembly artifact.
	AssemblyID string
	Version    string
	Hash       string
	Env        string

	// LogicalOperationID is a stable identifier for the logical operation
	// being performed. It is preserved across restarts and used for
	// idempotency and diagnostics.
	LogicalOperationID core.ID

	// AttemptID is the per-invocation attempt identifier for the current
	// dispatch generation. It rotates when a wait is resolved, a retry is
	// resumed, or recovery re-dispatches work; wait entry never rotates it.
	// LogicalOperationID remains unchanged for the whole logical operation.
	AttemptID core.ID
}

func NewExecution(blueprint *types.ExecutionBlueprint, correlationID core.ID, instanceID core.ID, assemblyID, version, hash, env string) (*Execution, error) {
	if blueprint == nil {
		return nil, errors.New("execution blueprint is required")
	}
	if correlationID == "" {
		correlationID = core.NewID("corr_")
	}
	states := make(map[core.ID]CapabilityExecutionState, len(blueprint.Nodes))
	joinState := make(map[core.ID]*joinStateInfo)
	for capabilityID, node := range blueprint.Nodes {
		states[capabilityID] = CapabilityExecutionState{Status: CapabilityPending}
		// Every capability with an incoming edge is a join target: it becomes
		// ready only once its predecessor bindings are satisfied. The state must
		// exist up front, because contributions arrive through the scheduler and
		// nothing else may create it lazily under a different lock.
		if len(node.Predecessors) > 0 {
			joinState[capabilityID] = newJoinState()
		}
	}
	return &Execution{
		ID:                 core.NewID("exec_"),
		CorrelationID:      correlationID,
		InstanceID:         instanceID,
		Blueprint:          blueprint,
		status:             StatusPending,
		initialParams:      make(map[string]any),
		params:             make(map[core.ID]map[string]any),
		results:            make(map[core.ID]map[string]any),
		states:             states,
		done:               make(chan struct{}),
		joinState:          joinState,
		AssemblyID:         assemblyID,
		Version:            version,
		Hash:               hash,
		Env:                env,
		LogicalOperationID: core.NewID("logop_"),
		AttemptID:          core.NewID("attempt_"),
	}, nil
}

// signalTerminal closes the done channel. It must be called exactly once,
// and only by a mutator that has already transitioned the execution into a
// terminal status (the bool-returning terminators are the sole valid callers).
func (e *Execution) signalTerminal() {
	select {
	case <-e.done:
	default:
		close(e.done)
	}
}

// dispatchOwnershipConfirmationKey carries a claim-specific synchronous
// ownership check across the engine/scheduler boundary. Durable wait transitions
// invoke it only after acquiring the execution transition guard.
type dispatchOwnershipConfirmationKey struct{}

// WithDispatchOwnershipConfirmation attaches the active dispatch claim's
// confirmation callback to ctx. A nil callback leaves ctx unchanged.
func WithDispatchOwnershipConfirmation(ctx context.Context, confirm func(context.Context) error) context.Context {
	if confirm == nil {
		return ctx
	}
	return context.WithValue(ctx, dispatchOwnershipConfirmationKey{}, confirm)
}

// DispatchClaimIdentity identifies the exact intent generation and worker token
// currently executing. It is distinct from runtime-owner identity.
type DispatchClaimIdentity struct {
	ExecutionID   core.ID
	CapabilityID  core.ID
	AttemptID     core.ID
	ClaimOwner    string
	RuntimeOwner  string
	OwnerRevision uint64
}

type dispatchClaimIdentityKey struct{}

// WithDispatchClaimIdentity attaches the exact durable claim to a context.
func WithDispatchClaimIdentity(ctx context.Context, identity DispatchClaimIdentity) context.Context {
	return context.WithValue(ctx, dispatchClaimIdentityKey{}, identity)
}

// DispatchClaimFromContext returns the claim identity attached to ctx.
func DispatchClaimFromContext(ctx context.Context) (DispatchClaimIdentity, bool) {
	identity, ok := ctx.Value(dispatchClaimIdentityKey{}).(DispatchClaimIdentity)
	return identity, ok
}

// ConfirmDispatchOwnership synchronously confirms the current dispatch claim.
// Callers that mutate an execution should invoke it from inside RunTransition,
// immediately before the mutation and durable commit.
func ConfirmDispatchOwnership(ctx context.Context) error {
	confirm, ok := ctx.Value(dispatchOwnershipConfirmationKey{}).(func(context.Context) error)
	if !ok {
		return nil
	}
	confirmCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return confirm(confirmCtx)
}

// RunTransition serializes one composite state transition on this Execution
// value. fn must validate, mutate, and commit exactly once. It must not publish
// events or wait on another driver of the same execution, because the guard is
// held for the whole callback. Publish only after RunTransition returns.
//
// RunTransition is non-reentrant: fn must not call RunTransition again on this
// Execution, or it will deadlock.
//
// Lock order is transitionMu -> store saveMu -> e.mu. Store commit methods take
// saveMu and domain mutators take e.mu; neither takes transitionMu, so a caller
// must never hold saveMu or e.mu when entering RunTransition. The store's
// revision compare-and-swap remains the backstop for a distinct stale copy.
func (e *Execution) RunTransition(fn func() error) error {
	e.transitionMu.Lock()
	defer e.transitionMu.Unlock()
	return fn()
}

// rotateAttemptIDLocked starts a new dispatch generation. The caller must hold
// e.mu and must commit the transition that announces the fresh invocation in
// the same critical section; a bare rotation would orphan the generation's
// durable dispatch. LogicalOperationID is deliberately never rotated.
func (e *Execution) rotateAttemptIDLocked() {
	e.AttemptID = core.NewID("attempt_")
}

func (e *Execution) Start(initialParams map[string]any, initialCapabilityCount int) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.status != StatusPending {
		return fmt.Errorf("execution %s cannot start from status %s", e.ID, e.status)
	}
	if initialCapabilityCount <= 0 {
		return errors.New("execution must start with at least one entry capability")
	}
	now := time.Now().UTC()
	e.status = StatusRunning
	e.startedAt = &now
	e.inFlight = initialCapabilityCount
	e.initialParams = data.CanonicalMap(initialParams)
	return nil
}

func (e *Execution) MarkCapabilityReady(capabilityID core.ID, input map[string]any) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.status != StatusRunning {
		return fmt.Errorf("execution %s is not running", e.ID)
	}
	state, exists := e.states[capabilityID]
	if !exists {
		return fmt.Errorf("capability %s is not in the blueprint", capabilityID)
	}
	if state.Status != CapabilityPending {
		return fmt.Errorf("capability %s cannot become ready from %s", capabilityID, state.Status)
	}
	state.Status = CapabilityReady
	e.states[capabilityID] = state
	e.params[capabilityID] = data.CanonicalMap(input)
	return nil
}

// Signal resolves a wait without a delivered payload. It is retained for the
// existing instance-scoped signal handler and behaves exactly like ResolveWait
// called with a nil payload.
func (e *Execution) Signal(capabilityID core.ID) error {
	return e.ResolveWait(capabilityID, nil)
}

func (e *Execution) MarkCapabilityRunning(capabilityID core.ID) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	state, exists := e.states[capabilityID]
	if !exists {
		return fmt.Errorf("capability %s is not in the blueprint", capabilityID)
	}
	if state.Status != CapabilityReady {
		return fmt.Errorf("capability %s cannot run from %s", capabilityID, state.Status)
	}
	now := time.Now().UTC()
	state.Status = CapabilityRunning
	state.StartedAt = &now
	e.states[capabilityID] = state
	return nil
}

func (e *Execution) MarkCapabilityCompleted(capabilityID core.ID, output map[string]any) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	state, exists := e.states[capabilityID]
	if !exists {
		return fmt.Errorf("capability %s is not in the blueprint", capabilityID)
	}
	if state.Status != CapabilityRunning {
		return fmt.Errorf("capability %s cannot complete from %s", capabilityID, state.Status)
	}
	now := time.Now().UTC()
	state.Status = CapabilityCompleted
	state.CompletedAt = &now
	e.states[capabilityID] = state
	e.results[capabilityID] = data.CanonicalMap(output)
	return nil
}

// MarkCapabilityFailed records a capability's failure.
//
// A capability that already reported an outcome keeps it. The engine observes an
// aborted invocation *after* a cancellation has already been recorded, and that
// late error is a consequence of the stop somebody else requested -- reporting it
// as a capability failure would blame the implementation for a decision it did
// not make, and would overwrite a success the runtime had legitimately reported.
//
// It reports whether the state changed so the caller can skip announcing an
// outcome the execution no longer holds.
func (e *Execution) MarkCapabilityFailed(capabilityID core.ID, err error) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	state, exists := e.states[capabilityID]
	if !exists {
		return false
	}
	if isTerminalCapability(state.Status) {
		return false
	}
	now := time.Now().UTC()
	state.Status = CapabilityFailed
	state.CompletedAt = &now
	if err != nil {
		state.Error = err.Error()
	}
	e.states[capabilityID] = state
	return true
}

// MarkCapabilityCancelled records that a capability stopped without reaching an
// outcome of its own, because something outside it ended first.
//
// This is deliberately not the same record as MarkCapabilityFailed. A capability
// stopped because the execution was cancelled, or because a sibling failed, did
// not break, and recording it as a fault blames an implementation for a decision
// it did not make — and, because the failure carries no distinguishing type,
// leaves a consumer with no way to tell the two apart except by reading the
// message text.
//
// It reports whether the state changed, for the same reason as
// MarkCapabilityFailed: the engine can observe a stop after the execution has
// already recorded an outcome for this capability, and must not overwrite it.
//
// If the capability is a join target, this also propagates the cancellation
// to the join state so that any pending join involving this capability's
// predecessors will be discarded (R3-23).
func (e *Execution) MarkCapabilityCancelled(capabilityID core.ID, reason error) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	state, exists := e.states[capabilityID]
	if !exists {
		return false
	}
	if isTerminalCapability(state.Status) {
		return false
	}
	now := time.Now().UTC()
	state.Status = CapabilityCancelled
	state.CompletedAt = &now
	if reason != nil {
		state.Error = reason.Error()
	}
	e.states[capabilityID] = state
	// If this capability is a join target, propagate cancellation to join state
	// so that any pending joins involving its predecessor bindings are discarded.
	ji, isJoinTarget := e.joinState[capabilityID]
	if isJoinTarget && ji != nil {
		e.PropagateCancellationToJoins()
	}
	return true
}

// isTerminalCapability reports whether a capability state is final. Pending, ready,
// and running are not: work may still be scheduled or is still in flight.
func isTerminalCapability(status CapabilityStatus) bool {
	switch status {
	case CapabilityCompleted, CapabilityFailed, CapabilityCancelled, CapabilityDetached:
		return true
	default:
		return false
	}
}

// SeedInitialParams records the input a pending execution was created with.
//
// Execute persists the execution before the scheduler starts it, so the start
// payload is not durable yet. Recording the input on the pending record is what
// lets recovery start that execution after a crash instead of losing the input
// that only existed in an in-memory event.
func (e *Execution) SeedInitialParams(params map[string]any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.status != StatusPending {
		return
	}
	e.initialParams = data.CanonicalMap(params)
}

// RecoverableDispatch prepares a running execution for recovery and returns the
// capabilities that must be dispatched again.
//
// A capability recorded as running has an unknown external outcome: the process
// stopped while it may have been executing. Recovery follows the at-least-once
// policy, so it is returned to ready and dispatched again under a fresh attempt
// identity shared by every capability in this recovery wave. A capability
// already recorded as ready is returned as-is.
//
// Pending entry capabilities and joins whose predecessor bindings are all
// recorded are also made ready; both cover snapshots written before the current
// atomic transition boundary.
//
// Each resumed wait records its timer or deadline resume cause so recovery
// dispatches the same executor resume input as an in-process resolution.
//
// Only elapsed time-based waits resume here. A capability in RetryWait resumes
// when its NextAttemptAt has elapsed. A capability in Waiting resumes only when
// it is a timer or deadline wait with a non-nil, elapsed WaitUntil; a nil
// WaitUntil never means "due" and a signal wait never resumes from recovery
// alone. Waits that do not resume stay waiting and are not counted as in-flight
// work, because they occupy no worker.
//
// The returned IDs are sorted so replay is deterministic. The in-flight count is
// rebuilt from the recovered states rather than trusted blindly, because it is
// the scheduler's accounting for work that may no longer exist. The derived
// execution status is re-derived at the end, so a fully waiting execution that
// resumes elapsed work becomes running again while a non-due wait stays waiting.
//
// This method is single-shot per recovery: a capability already recorded as
// ready is returned again if called twice. Exactly-once dispatch rests on the
// scheduler calling it once inside its clear-intents/commit/publish sequence,
// not on this method being idempotent.
func (e *Execution) RecoverableDispatch() []core.ID {
	e.mu.Lock()
	defer e.mu.Unlock()
	if (e.status != StatusRunning && e.status != StatusWaiting) || e.Blueprint == nil {
		return nil
	}

	dispatch := make([]core.ID, 0, len(e.states))
	active := 0
	now := time.Now().UTC()
	for capabilityID, state := range e.states {
		switch state.Status {
		case CapabilityRunning:
			state.Status = CapabilityReady
			e.states[capabilityID] = state
			dispatch = append(dispatch, capabilityID)
			active++
		case CapabilityReady:
			dispatch = append(dispatch, capabilityID)
			active++
		case CapabilityRetryWait:
			if state.NextAttemptAt != nil && !state.NextAttemptAt.After(now) {
				state.Status = CapabilityReady
				state.NextAttemptAt = nil
				state.Resume = &CapabilityResume{Cause: ResumeCauseTimer}
				e.states[capabilityID] = state
				dispatch = append(dispatch, capabilityID)
				active++
			}
		case CapabilityWaiting:
			if isElapsedTimerWait(state, now) {
				resume := &CapabilityResume{Cause: resumeCauseForWaitType(state.WaitType)}
				e.clearWaitMetadataLocked(&state)
				state.Status = CapabilityReady
				state.Resume = resume
				e.states[capabilityID] = state
				dispatch = append(dispatch, capabilityID)
				active++
			}
		case CapabilityPending:
			if e.recoverPendingLocked(capabilityID, &state) {
				dispatch = append(dispatch, capabilityID)
				active++
			}
		}
	}
	sort.Slice(dispatch, func(i, j int) bool { return dispatch[i] < dispatch[j] })
	if len(dispatch) > 0 {
		e.rotateAttemptIDLocked()
	}
	e.inFlight = active
	e.refreshStatusLocked()
	return dispatch
}

// isElapsedTimerWait reports whether a waiting capability is a time-based wait
// whose deadline has passed. A nil WaitUntil is never due, and a signal wait is
// never resumed by the elapsed-time path alone.
func isElapsedTimerWait(state CapabilityExecutionState, now time.Time) bool {
	if state.WaitType != WaitTypeTimer && state.WaitType != WaitTypeDeadline {
		return false
	}
	return state.WaitUntil != nil && !state.WaitUntil.After(now)
}

// recoverPendingLocked makes a pending capability ready when its recorded
// state already satisfies it. The caller must hold e.mu.
func (e *Execution) recoverPendingLocked(capabilityID core.ID, state *CapabilityExecutionState) bool {
	node, exists := e.Blueprint.Nodes[capabilityID]
	if !exists {
		return false
	}
	if len(node.Predecessors) == 0 {
		for _, entryID := range e.Blueprint.EntryCapabilityIDs {
			if entryID != capabilityID {
				continue
			}
			state.Status = CapabilityReady
			e.states[capabilityID] = *state
			if _, recorded := e.params[capabilityID]; !recorded {
				e.params[capabilityID] = data.CanonicalMap(e.initialParams)
			}
			return true
		}
		return false
	}

	ji, exists := e.joinState[capabilityID]
	if !exists || ji == nil {
		return false
	}
	if !ji.Dispatched {
		for _, predecessor := range node.Predecessors {
			if !ji.CompletedBindings[predecessor.BindingID] {
				return false
			}
		}
		// The join became ready in the previous process but the crash happened
		// before the target's state was written. Recording the dispatch here is
		// what closes that window without dispatching the target twice.
		ji.Dispatched = true
	}
	merged := make(map[string]any)
	for _, predecessor := range node.Predecessors {
		mergeInto(merged, ji.PredecessorInputs[predecessor.BindingID])
	}
	state.Status = CapabilityReady
	e.states[capabilityID] = *state
	e.params[capabilityID] = data.CanonicalMap(merged)
	return true
}

func (e *Execution) CompleteCurrentAndSchedule(nextCapabilityCount int) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.status != StatusRunning {
		return e.inFlight, fmt.Errorf("execution %s is not running", e.ID)
	}
	if e.inFlight <= 0 {
		return e.inFlight, errors.New("execution in-flight counter is invalid")
	}
	// The capability that just reported an outcome is no longer in flight. Any
	// capabilities scheduled from its completion replace it, so the count moves
	// by nextCapabilityCount-1. That is true even when nothing is scheduled (a
	// blocked fan-in or a detached hand-off): the completed capability must
	// still be removed, or the execution can never drain.
	e.inFlight += nextCapabilityCount - 1
	return e.inFlight, nil
}

// PropagateFailureToJoins records which predecessor bindings of join targets
// have permanently failed. This enforces the "one failure fails the execution"
// semantics for fan-in: if a required predecessor permanently fails, the join
// cannot be satisfied and the execution fails. The caller must already hold e.mu
// or ensure external synchronization.
func (e *Execution) PropagateFailureToJoins() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.Blueprint == nil {
		return
	}
	for capabilityID, node := range e.Blueprint.Nodes {
		ji, isJoinTarget := e.joinState[capabilityID]
		if !isJoinTarget || ji == nil {
			continue
		}
		for _, predecessor := range node.Predecessors {
			if ji.FailedBindings != nil && ji.FailedBindings[predecessor.BindingID] {
				continue
			}
			if ji.FailedBindings == nil {
				ji.FailedBindings = make(map[core.ID]bool)
			}
			ji.FailedBindings[predecessor.BindingID] = true
		}
	}
}

// PropagateCancellationToJoins records which predecessor bindings of join targets
// have been cancelled. This enforces the "cancelled predecessor discards the join"
// semantics: if a required predecessor has been cancelled, the join cannot be
// satisfied and buffered inputs are discarded. The caller must already hold e.mu
// or ensure external synchronization.
func (e *Execution) PropagateCancellationToJoins() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.Blueprint == nil {
		return
	}
	for capabilityID, node := range e.Blueprint.Nodes {
		ji, isJoinTarget := e.joinState[capabilityID]
		if !isJoinTarget || ji == nil {
			continue
		}
		for _, predecessor := range node.Predecessors {
			if ji.CancelledBindings != nil && ji.CancelledBindings[predecessor.BindingID] {
				continue
			}
			if ji.CancelledBindings == nil {
				ji.CancelledBindings = make(map[core.ID]bool)
			}
			ji.CancelledBindings[predecessor.BindingID] = true
		}
	}
}

func (e *Execution) MarkCompleted() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.status != StatusRunning {
		return false
	}
	now := time.Now().UTC()
	e.status = StatusCompleted
	e.completedAt = &now
	e.signalTerminal()
	return true
}

func (e *Execution) MarkFailed(err error) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.isTerminalLocked() {
		return false
	}
	now := time.Now().UTC()
	e.status = StatusFailed
	e.completedAt = &now
	// The execution is terminal, so nothing is in flight any more. Capabilities
	// that never ran keep whatever status they had, but the counter must not
	// leave a snapshot claiming work is outstanding on a finished execution.
	e.inFlight = 0
	if err != nil {
		e.executionError = err.Error()
	}
	e.signalTerminal()
	return true
}

// MarkCancelled ends an execution that was cancelled before it completed,
// abandoning every capability that had not yet reported an outcome.
//
// Cancellation is not failure and is reported separately. A cancelled capability
// may have been perfectly healthy; it simply was not allowed to finish, and
// whoever reads the execution needs to be able to tell that apart from a
// capability that broke. Keeping the two apart is also what lets a deadline stay
// a failure: an exceeded timeout is something the author must fix, while a
// cancellation is a decision somebody took.
func (e *Execution) MarkCancelled(reason error) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.isTerminalLocked() {
		return false
	}
	now := time.Now().UTC()
	e.status = StatusCancelled
	e.completedAt = &now
	e.inFlight = 0
	e.joinState = make(map[core.ID]*joinStateInfo)
	for capabilityID, state := range e.states {
		// Anything already terminal -- completed, failed, or handed off to a
		// detached task -- reported its own outcome and keeps it. Cancelling must
		// not rewrite history, and a detached task is cancelled through its own
		// scope, not by cancelling the execution that handed it off.
		if isTerminalCapability(state.Status) {
			continue
		}
		state.Status = CapabilityCancelled
		state.CompletedAt = &now
		if reason != nil {
			state.Error = reason.Error()
		}
		e.states[capabilityID] = state
	}
	if reason != nil {
		e.executionError = reason.Error()
	}
	e.signalTerminal()
	return true
}

// MarkCommitFailed overrides an optimistically-completed execution when its
// completion could not be durably committed.
//
// Durable mode marks an execution completed in memory, then commits that
// snapshot before announcing it. If the commit fails, the completion exists only
// in memory: a restart would recover the execution as unfinished. Reporting the
// success anyway would tell a caller their work concluded when the durable record
// says otherwise, so the execution is reclassified as failed and the commit
// failure becomes its reason.
//
// It only overrides a completed execution. A failure or cancellation already
// carries its own reason and must not be rewritten by a later bookkeeping error.
// The done channel was already closed by the optimistic completion, so a caller
// that observed success before the commit cannot be un-notified; durable mode
// treats an uncommitted completion as a failure regardless, and that window is
// the documented cost of committing after the in-memory transition.
func (e *Execution) MarkCommitFailed(err error) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.status != StatusCompleted {
		return false
	}
	e.status = StatusFailed
	e.inFlight = 0
	if err != nil {
		e.executionError = err.Error()
	}
	return true
}

func (e *Execution) isTerminalLocked() bool {
	return e.status == StatusCompleted || e.status == StatusFailed || e.status == StatusCancelled
}

func (e *Execution) IsTerminal() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.isTerminalLocked()
}

// Revision reports the durable revision this execution was last saved at. A
// newly created execution has revision 0 until its first successful Add.
func (e *Execution) Revision() uint64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.revision
}

func (e *Execution) setRevision(revision uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.revision = revision
}

func (e *Execution) Params(capabilityID core.ID) map[string]any {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return data.CanonicalMap(e.params[capabilityID])
}

func (e *Execution) Result(capabilityID core.ID) map[string]any {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return data.CanonicalMap(e.results[capabilityID])
}

func (e *Execution) InitialParams() map[string]any {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return data.CanonicalMap(e.initialParams)
}

// ResolveAssemblyResult resolves the Assembly result fields from the blueprint's
// result contract. It recursively resolves composite ValueRef trees against the
// execution's recorded capability results/params and initial params. Returns the
// assembled result object, or an error if any field cannot be resolved.
// core.ErrNotTerminal is returned only when a genuinely non-terminal execution
// state prevents resolution (e.g. a referenced capability result is not yet
// recorded).
func (e *Execution) ResolveAssemblyResult() (map[string]any, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.Blueprint == nil || e.Blueprint.Result == nil {
		return nil, nil // No result contract defined
	}

	result := make(map[string]any, len(e.Blueprint.Result.Fields))
	for _, field := range e.Blueprint.Result.Fields {
		if field.Source == nil {
			return nil, fmt.Errorf("assembly result field %q has no source", field.Name)
		}
		if err := field.Source.Validate(); err != nil {
			return nil, fmt.Errorf("assembly result field %q has invalid source: %w", field.Name, err)
		}
		value, err := resolveAssemblyResultFieldLocked(e, *field.Source)
		if err != nil {
			return nil, fmt.Errorf("assembly result field %q: %w", field.Name, err)
		}
		result[field.Name] = value
	}
	return result, nil
}

// resolveAssemblyResultFieldLocked resolves a single ValueRef against the
// execution snapshot. The caller must hold e.mu. Composite array/object refs are
// resolved recursively; core.ErrNotTerminal is returned only when a referenced
// capability result has not been recorded yet.
func resolveAssemblyResultFieldLocked(e *Execution, source core.ValueRef) (any, error) {
	return resolveValueRefFromExecution(e, source, 0)
}

func resolveValueRefFromExecution(e *Execution, source core.ValueRef, depth int) (any, error) {
	if depth > 64 {
		return nil, fmt.Errorf("value ref depth %d exceeds maximum of 64", depth)
	}
	switch source.Kind {
	case core.ValueRefCapabilityResult:
		capResult, ok := e.results[core.ID(source.Capability)]
		if !ok {
			return nil, core.ErrNotTerminal
		}
		return pathValue(capResult, source.Path, source)
	case core.ValueRefCapabilityParams:
		capParams, ok := e.params[core.ID(source.Capability)]
		if !ok {
			return nil, fmt.Errorf("capability %q params not found", source.Capability)
		}
		return pathValue(capParams, source.Path, source)
	case core.ValueRefAssemblyParams:
		return pathValue(e.initialParams, source.Path, source)
	case core.ValueRefLiteral:
		return source.Value, nil
	case core.ValueRefVariable:
		return nil, fmt.Errorf("%s references are not resolvable: no variable provider is registered", source.Kind)
	case core.ValueRefArray:
		items := make([]any, 0, len(source.Items))
		for _, item := range source.Items {
			value, err := resolveValueRefFromExecution(e, item, depth+1)
			if err != nil {
				return nil, err
			}
			items = append(items, value)
		}
		return items, nil
	case core.ValueRefObject:
		fields := make(map[string]any, len(source.Fields))
		keys := make([]string, 0, len(source.Fields))
		for name := range source.Fields {
			keys = append(keys, name)
		}
		sort.Strings(keys)
		for _, name := range keys {
			value, err := resolveValueRefFromExecution(e, source.Fields[name], depth+1)
			if err != nil {
				return nil, err
			}
			fields[name] = value
		}
		return fields, nil
	default:
		return nil, fmt.Errorf("unknown reference kind %q", source.Kind)
	}
}

// pathValue walks a ValueRef path into a payload map. A missing key or a
// non-object intermediate reports an error with the reference rendered, so a
// failed binding names the exact field that was absent.
//
// pathValue serves all three source kinds (capabilityResult, capabilityParams,
// assemblyParams). The compiler canonicalizes ValueRef.Path segments to lower
// snake_case, but payload maps keep author-provided keys. We therefore
// normalize only the lookup (exact key first, then keys whose CamelToSnake
// matches the segment) and never rewrite payload keys or returned subtrees.
func pathValue(payload any, path []string, source core.ValueRef) (any, error) {
	if len(path) == 0 {
		return payload, nil
	}
	current := payload
	for i, segment := range path {
		m, ok := current.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s reference path %q: expected object at %q, got %T", source.Kind, strings.Join(path[:i+1], "."), segment, current)
		}
		next, ok := m[segment]
		if !ok {
			var matches []string
			for k := range m {
				if core.CamelToSnake(k) == segment {
					matches = append(matches, k)
				}
			}
			switch len(matches) {
			case 0:
				return nil, fmt.Errorf("%s reference path %q: key %q not found", source.Kind, strings.Join(path[:i+1], "."), segment)
			case 1:
				next = m[matches[0]]
			default:
				sort.Strings(matches)
				return nil, fmt.Errorf("%s reference path %q: key %q is ambiguous; matching keys: %s", source.Kind, strings.Join(path[:i+1], "."), segment, strings.Join(matches, ", "))
			}
		}
		if i == len(path)-1 {
			return next, nil
		}
		current = next
	}
	return nil, fmt.Errorf("%s reference path %q: unexpected end", source.Kind, strings.Join(path, "."))
}

// joinStateInfo holds the completion and contribution state for a join target
// capability. It is created for every capability with at least one incoming edge.
type joinStateInfo struct {
	CompletedBindings map[core.ID]bool
	PredecessorInputs map[core.ID]map[string]any
	FailedBindings    map[core.ID]bool
	CancelledBindings map[core.ID]bool
	Dispatched        bool
}

func newJoinState() *joinStateInfo {
	return &joinStateInfo{
		CompletedBindings: make(map[core.ID]bool),
		PredecessorInputs: make(map[core.ID]map[string]any),
		FailedBindings:    make(map[core.ID]bool),
		CancelledBindings: make(map[core.ID]bool),
	}
}

// RecordJoinContribution records one predecessor binding's contribution to a
// join target and reports whether this call completed the join.
//
// It is atomic and idempotent: only the call that satisfies the final required
// predecessor returns ready=true, so a target can never be dispatched twice even
// if completion events arrive concurrently or more than once. A call made after
// the target was dispatched returns false and contributes nothing further.
//
// If any predecessor binding has been cancelled, the join cannot be satisfied
// and this call discards its input and returns ready=false. This implements
// R3-23: cancellation with a pending join discards buffered inputs and the
// join never fires.
//
// partialInput is the target params produced by this predecessor's binding
// mappings. Contributions are merged in blueprint predecessor order (binding ID,
// then capability ID), which makes the merged input deterministic regardless of
// completion order; target paths are disjoint by construction (R3-4).
func (e *Execution) RecordJoinContribution(capabilityID core.ID, bindingID core.ID, partialInput map[string]any) (bool, map[string]any, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.Blueprint == nil {
		return false, nil, fmt.Errorf("execution %s has no blueprint; cannot record join contribution", e.ID)
	}
	node, exists := e.Blueprint.Nodes[capabilityID]
	if !exists {
		return false, nil, fmt.Errorf("capability %s is not in the blueprint", capabilityID)
	}
	ji, exists := e.joinState[capabilityID]
	if !exists {
		return false, nil, fmt.Errorf("capability %s is not a join target", capabilityID)
	}
	if ji.Dispatched {
		return false, nil, nil
	}
	if ji.CompletedBindings == nil {
		ji.CompletedBindings = make(map[core.ID]bool)
	}
	if ji.PredecessorInputs == nil {
		ji.PredecessorInputs = make(map[core.ID]map[string]any)
	}
	if ji.CancelledBindings == nil {
		ji.CancelledBindings = make(map[core.ID]bool)
	}

	// If any predecessor binding has been cancelled, the join cannot be
	// satisfied. Discard this contribution and return ready=false.
	if ji.CancelledBindings[bindingID] {
		return false, nil, nil
	}

	ji.CompletedBindings[bindingID] = true
	ji.PredecessorInputs[bindingID] = data.CanonicalMap(partialInput)

	// Readiness is decided from the blueprint's predecessor set, not from the
	// number of contributions received: a stray or unknown binding can never
	// satisfy a join.
	// However, if any predecessor is cancelled, the join cannot fire.
	cancelledAny := false
	for _, predecessor := range node.Predecessors {
		if ji.CancelledBindings[predecessor.BindingID] {
			cancelledAny = true
			break
		}
		if !ji.CompletedBindings[predecessor.BindingID] {
			return false, nil, nil
		}
	}
	// If any predecessor was cancelled, discard the join and return ready=false.
	if cancelledAny {
		// Reset the just-set completion so the join can be retried if desired,
		// but since the capability is cancelled, it won't help. We keep the
		// state as-is to record the cancellation, but the join will never fire.
		ji.Dispatched = true // Prevent further contributions
		return false, nil, nil
	}

	ji.Dispatched = true
	merged := make(map[string]any)
	for _, predecessor := range node.Predecessors {
		mergeInto(merged, ji.PredecessorInputs[predecessor.BindingID])
	}
	return true, merged, nil
}

// JoinState returns a deep copy of the target's join state for serialization.
// It returns nil for a capability that is not a join target.
func (e *Execution) JoinState(capabilityID core.ID) *JoinState {
	e.mu.RLock()
	defer e.mu.RUnlock()
	ji, exists := e.joinState[capabilityID]
	if !exists {
		return nil
	}
	return ji.snapshot()
}

// joinStateSnapshot returns a serializable copy. The caller must hold e.mu.
func (ji *joinStateInfo) snapshot() *JoinState {
	completed := make([]core.ID, 0, len(ji.CompletedBindings))
	for bindingID, done := range ji.CompletedBindings {
		if done {
			completed = append(completed, bindingID)
		}
	}
	inputs := make(map[core.ID]map[string]any, len(ji.PredecessorInputs))
	for bindingID, input := range ji.PredecessorInputs {
		inputs[bindingID] = data.CanonicalMap(input)
	}
	return &JoinState{
		CompletedBindings: completed,
		PredecessorInputs: inputs,
		Dispatched:        ji.Dispatched,
	}
}

func joinStateFromSnapshot(snapshot *JoinState) *joinStateInfo {
	ji := newJoinState()
	if snapshot == nil {
		return ji
	}
	for _, bindingID := range snapshot.CompletedBindings {
		ji.CompletedBindings[bindingID] = true
	}
	for bindingID, input := range snapshot.PredecessorInputs {
		ji.PredecessorInputs[bindingID] = data.CanonicalMap(input)
	}
	ji.Dispatched = snapshot.Dispatched
	return ji
}

// mergeInto deep-merges src into dst. Object values are merged recursively so
// two bindings targeting sibling paths ("profile.name" and "profile.age") both
// survive. Leaf paths are disjoint by construction, so leaf overwrites only
// occur when a caller supplies duplicate paths, which the compiler rejects.
func mergeInto(dst, src map[string]any) {
	for key, value := range src {
		if existing, ok := dst[key].(map[string]any); ok {
			if incoming, ok := value.(map[string]any); ok {
				mergeInto(existing, incoming)
				continue
			}
		}
		dst[key] = value
	}
}

// JoinState is a serializable snapshot of a join target's completion state.
// It is returned by the Execution.JoinState method.
type JoinState struct {
	CompletedBindings []core.ID
	PredecessorInputs map[core.ID]map[string]any
	Dispatched        bool
}
