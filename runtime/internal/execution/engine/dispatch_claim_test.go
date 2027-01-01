package engine

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/contracts"
	"github.com/xiron-runtime/xiron/runtime/internal/event"
	exec "github.com/xiron-runtime/xiron/runtime/internal/execution"
	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	"github.com/xiron-runtime/xiron/runtime/internal/types"
	core "github.com/xiron-runtime/xiron/shared/types/core"
)

// claimCommitter models the intent lifecycle of the durable store: an intent is
// claimable only while it is available and unheld, and completing it removes it.
// A claim succeeds at most once, which is exactly the guarantee the engine relies
// on to avoid dispatching the same ready capability twice.
type claimCommitter struct {
	mu            sync.Mutex
	available     map[string]bool
	claimed       map[string]bool
	renewals      chan struct{}
	renewErr      error
	renewErrAfter int
	renewCount    int
}

func newClaimCommitter() *claimCommitter {
	return &claimCommitter{available: map[string]bool{}, claimed: map[string]bool{}}
}

func (c *claimCommitter) RenewDispatchIntent(context.Context, core.ID, core.ID, core.ID, string, time.Duration) error {
	c.mu.Lock()
	c.renewCount++
	count := c.renewCount
	err := c.renewErr
	if c.renewErrAfter > 0 && count <= c.renewErrAfter {
		err = nil
	}
	c.mu.Unlock()
	if c.renewals != nil {
		select {
		case c.renewals <- struct{}{}:
		default:
		}
	}
	return err
}

func claimKey(executionID, capabilityID, attemptID core.ID) string {
	return string(executionID) + "/" + string(capabilityID) + "/" + string(attemptID)
}

func (c *claimCommitter) allow(executionID, capabilityID, attemptID core.ID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.available[claimKey(executionID, capabilityID, attemptID)] = true
}

func (c *claimCommitter) SaveTransition(_ context.Context, _ *exec.Execution, _ []*exec.DispatchIntent, _ string, _ uint64) error {
	return nil
}

func (c *claimCommitter) ClaimDispatchIntent(_ context.Context, intent *exec.DispatchIntent, _ string, _ time.Duration) (*exec.DispatchIntent, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := claimKey(intent.ExecutionID, intent.CapabilityID, intent.AttemptID)
	if !c.available[key] || c.claimed[key] {
		return nil, false, nil
	}
	c.claimed[key] = true
	return intent, true, nil
}

func (c *claimCommitter) ReleaseDispatchIntent(_ context.Context, executionID, capabilityID, attemptID core.ID, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.claimed, claimKey(executionID, capabilityID, attemptID))
	return nil
}

func (c *claimCommitter) CompleteDispatchIntent(_ context.Context, executionID, capabilityID, attemptID core.ID, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := claimKey(executionID, capabilityID, attemptID)
	delete(c.claimed, key)
	delete(c.available, key)
	return nil
}

func (c *claimCommitter) SaveClaimedTransition(_ context.Context, _ *exec.Execution, capabilityID, attemptID core.ID, claimOwner, _ string, _ uint64) error {
	if capabilityID == "" || attemptID == "" || claimOwner == "" {
		return errors.New("claimed transition requires complete dispatch identity")
	}
	return nil
}

func (c *claimCommitter) ClaimFencingByOwner(context.Context, string) error {
	return nil
}

// gatedRuntime blocks inside Execute until the test releases it and counts every
// invocation, so a duplicate dispatch is observable as a second call.
type gatedRuntime struct {
	mu        sync.Mutex
	calls     int
	started   chan struct{}
	release   chan struct{}
	cancelled chan error
}

func newGatedRuntime() *gatedRuntime {
	return &gatedRuntime{started: make(chan struct{}, 8), release: make(chan struct{}), cancelled: make(chan error, 1)}
}

func (r *gatedRuntime) Execute(ctx context.Context, _ contracts.ExecutionContext) (contracts.CapabilityOutcome, error) {
	r.mu.Lock()
	r.calls++
	r.mu.Unlock()
	select {
	case r.started <- struct{}{}:
	default:
	}
	select {
	case <-r.release:
		return contracts.CapabilityOutcome{Result: map[string]any{}}, nil
	case <-ctx.Done():
		r.cancelled <- ctx.Err()
		return contracts.CapabilityOutcome{}, ctx.Err()
	}
}

func (r *gatedRuntime) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

type lateSuccessRuntime struct {
	started chan struct{}
	release chan struct{}
}

func (r *lateSuccessRuntime) Execute(context.Context, contracts.ExecutionContext) (contracts.CapabilityOutcome, error) {
	close(r.started)
	<-r.release
	return contracts.CapabilityOutcome{Result: map[string]any{"late": true}}, nil
}

func TestDispatchOwnershipConfirmationWaitsForTransitionGuard(t *testing.T) {
	execution, err := exec.NewExecution(claimBlueprint("guard"), core.NewID("corr_"), "inst_guard", "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	guardEntered := make(chan struct{})
	releaseGuard := make(chan struct{})
	confirmation := make(chan struct{}, 1)
	firstDone := make(chan error, 1)
	secondDone := make(chan error, 1)

	go func() {
		firstDone <- execution.RunTransition(func() error {
			close(guardEntered)
			<-releaseGuard
			return nil
		})
	}()
	select {
	case <-guardEntered:
	case <-time.After(time.Second):
		t.Fatal("first transition did not acquire guard")
	}

	ctx := exec.WithDispatchOwnershipConfirmation(context.Background(), func(context.Context) error {
		confirmation <- struct{}{}
		return nil
	})
	go func() {
		secondDone <- execution.RunTransition(func() error {
			return exec.ConfirmDispatchOwnership(ctx)
		})
	}()

	select {
	case <-confirmation:
		t.Fatal("ownership was confirmed before the transition guard was acquired")
	case <-time.After(50 * time.Millisecond):
	}
	close(releaseGuard)
	select {
	case <-confirmation:
	case <-time.After(time.Second):
		t.Fatal("ownership was not confirmed after acquiring the transition guard")
	}
	if err := <-firstDone; err != nil {
		t.Fatalf("first transition: %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second transition: %v", err)
	}
}

func claimBlueprint(capabilityID core.ID) *types.ExecutionBlueprint {
	return &types.ExecutionBlueprint{
		Metadata: core.Metadata{ID: "bp", Name: "claim", Version: "1.0.0"},
		Nodes: map[core.ID]types.ExecutionNode{capabilityID: {
			Capability: core.Capability{
				Metadata: core.Metadata{ID: capabilityID, Name: string(capabilityID), Version: "1.0.0"},
				Type:     core.ExecutorType("test:claim"),
			},
			Configurations: emptyConfigurations{},
		}},
		EntryCapabilityIDs: []core.ID{capabilityID},
	}
}

// nonRenewingCommitter intentionally exposes only the base durable contract.
// It models a backend that can claim work but cannot keep long-running claims
// alive; the engine must reject it before taking ownership.
type nonRenewingCommitter struct {
	contracts.TransitionCommitter
}

// TestClaimDispatchRejectsCommittersWithoutLeaseRenewal verifies the engine
// never starts durable work with a claim it cannot keep alive.
func TestClaimDispatchRejectsCommittersWithoutLeaseRenewal(t *testing.T) {
	execution, err := exec.NewExecution(claimBlueprint("cap"), core.NewID("corr_"), "inst_1", "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	if err := execution.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := execution.MarkCapabilityReady("cap", map[string]any{}); err != nil {
		t.Fatalf("MarkCapabilityReady: %v", err)
	}
	attemptID, _ := execution.AttemptIdentity()
	committer := newClaimCommitter()
	committer.allow(execution.ID, "cap", attemptID)
	engineInstance := &ExecutorEngine{
		committer: nonRenewingCommitter{TransitionCommitter: committer},
		owner:     "engine_test",
	}
	_, _, claimed, err := engineInstance.claimDispatch(context.Background(), execution, "cap", invocation{})
	if err == nil || !strings.Contains(err.Error(), "does not support lease renewal") {
		t.Fatalf("claimDispatch error = %v, want missing-renewal contract error", err)
	}
	if claimed {
		t.Fatal("claimDispatch reported a claim despite missing renewal support")
	}
	committer.mu.Lock()
	defer committer.mu.Unlock()
	if len(committer.claimed) != 0 {
		t.Fatalf("committer acquired claims %v before rejecting missing renewal support", committer.claimed)
	}
}

// TestEngineDispatchesAClaimedCapabilityOnce proves that the engine treats the
// dispatch intent as the unit of ownership: two announcements of the same
// readiness are dispatched once, because the first claim holds the intent and the
// second loses it. Without the claim, a duplicated or replayed ready event would
// run the capability twice.
func TestEngineDispatchesAClaimedCapabilityOnce(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bus := event.NewBus()
	store := exec.NewMemoryStore()
	scopes := exec.NewScopeRegistry(ctx)
	runtime := newGatedRuntime()
	committer := newClaimCommitter()

	engineInstance, err := NewExecutorEngine(bus, singleRuntimeRegistry{runtime: runtime}, store, scopes, 4, time.Second, WithTransitionCommitter(committer))
	if err != nil {
		t.Fatalf("New engine: %v", err)
	}

	execution, err := exec.NewExecution(claimBlueprint("cap"), core.NewID("corr_"), "inst_1", "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	if err := store.Add(context.Background(), execution); err != nil {
		t.Fatalf("store.Add: %v", err)
	}
	if err := execution.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("Start: %v", err)
	}
	input := execution.Params("cap")
	if err := execution.MarkCapabilityReady("cap", input); err != nil {
		t.Fatalf("MarkCapabilityReady: %v", err)
	}
	attemptID, _ := execution.AttemptIdentity()
	committer.allow(execution.ID, "cap", attemptID)

	go func() { _ = engineInstance.Run(ctx) }()

	payload := event.New(event.CapabilityReady, execution.ID, execution.CorrelationID, "cap", event.CapabilityReadyPayload{Params: input})
	if err := bus.Publish(ctx, payload); err != nil {
		t.Fatalf("publish CapabilityReady: %v", err)
	}
	if err := bus.Publish(ctx, payload); err != nil {
		t.Fatalf("publish duplicate CapabilityReady: %v", err)
	}

	select {
	case <-runtime.started:
	case <-time.After(5 * time.Second):
		t.Fatal("the capability was never invoked")
	}

	select {
	case <-runtime.started:
		t.Fatal("the same ready capability was dispatched more than once")
	case <-time.After(200 * time.Millisecond):
	}

	if got := runtime.count(); got != 1 {
		t.Fatalf("invocations = %d, want 1", got)
	}
	close(runtime.release)
}

// rotatingClaimCommitter models a peer capability resuming between a claim and
// its deferred completion. The peer rotation changes the execution's attempt
// generation while this worker still owns the intent it originally claimed.
type rotatingClaimCommitter struct {
	*claimCommitter
	execution       *exec.Execution
	claimAttempt    core.ID
	completeAttempt core.ID
}

func (c *rotatingClaimCommitter) ClaimDispatchIntent(ctx context.Context, intent *exec.DispatchIntent, owner string, lease time.Duration) (*exec.DispatchIntent, bool, error) {
	claimed, won, err := c.claimCommitter.ClaimDispatchIntent(ctx, intent, owner, lease)
	if err != nil || !won {
		return claimed, won, err
	}
	c.claimAttempt = intent.AttemptID
	if err := c.execution.ResumeRetryWait("peer"); err != nil {
		return nil, false, err
	}
	return claimed, won, nil
}

func (c *rotatingClaimCommitter) CompleteDispatchIntent(ctx context.Context, executionID, capabilityID, attemptID core.ID, owner string) error {
	c.completeAttempt = attemptID
	return c.claimCommitter.CompleteDispatchIntent(ctx, executionID, capabilityID, attemptID, owner)
}

// TestClaimDispatchKeepsClaimedAttemptAcrossPeerRotation proves ADR 0010 D3:
// completion addresses the generation that was claimed even when another
// capability rotates the shared execution before the worker finishes.
func TestClaimDispatchKeepsClaimedAttemptAcrossPeerRotation(t *testing.T) {
	bp := claimBlueprint("cap")
	bp.Nodes["peer"] = types.ExecutionNode{
		Capability: core.Capability{
			Metadata: core.Metadata{ID: "peer", Name: "peer", Version: "1.0.0"},
			Type:     core.ExecutorType("test:rotation"),
		},
		Configurations: emptyConfigurations{},
	}
	bp.EntryCapabilityIDs = append(bp.EntryCapabilityIDs, "peer")

	execution, err := exec.NewExecution(bp, core.NewID("corr_"), "inst_1", "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	if err := execution.Start(map[string]any{}, 2); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := execution.MarkCapabilityReady("cap", map[string]any{}); err != nil {
		t.Fatalf("MarkCapabilityReady: %v", err)
	}
	if err := execution.MarkCapabilityRunning("cap"); err != nil {
		t.Fatalf("MarkCapabilityRunning: %v", err)
	}
	if err := execution.BeginRetryWait("peer", time.Now().UTC().Add(time.Hour)); err != nil {
		t.Fatalf("BeginRetryWait: %v", err)
	}
	prior, _ := execution.AttemptIdentity()

	committer := &rotatingClaimCommitter{claimCommitter: newClaimCommitter(), execution: execution}
	committer.allow(execution.ID, "cap", prior)
	engineInstance := &ExecutorEngine{committer: committer, owner: "engine_test"}

	_, release, claimed, err := engineInstance.claimDispatch(context.Background(), execution, "cap", invocation{})
	if err != nil || !claimed {
		t.Fatalf("claimDispatch = (claimed %v, err %v), want a claim", claimed, err)
	}
	if current, _ := execution.AttemptIdentity(); current == prior {
		t.Fatal("peer resume did not rotate the generation")
	}
	release()
	if committer.claimAttempt != prior {
		t.Fatalf("claimed attempt = %q, want %q", committer.claimAttempt, prior)
	}
	if committer.completeAttempt != committer.claimAttempt {
		t.Fatalf("completed attempt = %q, want the claimed attempt %q", committer.completeAttempt, committer.claimAttempt)
	}
	_, orphaned, err := committer.ClaimDispatchIntent(context.Background(), exec.NewDispatchIntent(execution.ID, "cap", committer.claimAttempt), "probe", time.Minute)
	if err != nil || orphaned {
		t.Fatalf("claimed generation still has a ready entry: ok=%v err=%v", orphaned, err)
	}
}

// TestEngineRenewsDispatchLeaseDuringLongRunningInvocation verifies that the
// engine keeps durable ownership alive while a capability is still executing.
// The deliberately short lease makes the heartbeat observable without a
// slow wall-clock test or waiting for the production default lease to expire.
func TestEngineRenewsDispatchLeaseDuringLongRunningInvocation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bus := event.NewBus()
	store := exec.NewMemoryStore()
	scopes := exec.NewScopeRegistry(ctx)
	runtime := newGatedRuntime()
	committer := newClaimCommitter()
	committer.renewals = make(chan struct{}, 4)

	engineInstance, err := NewExecutorEngine(
		bus, singleRuntimeRegistry{runtime: runtime}, store, scopes, 2, time.Second,
		WithTransitionCommitter(committer), WithDispatchLease(60*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("New engine: %v", err)
	}
	execution, err := exec.NewExecution(claimBlueprint("cap"), core.NewID("corr_"), "inst_1", "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	if err := store.Add(ctx, execution); err != nil {
		t.Fatalf("store.Add: %v", err)
	}
	if err := execution.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("Start: %v", err)
	}
	input := execution.Params("cap")
	if err := execution.MarkCapabilityReady("cap", input); err != nil {
		t.Fatalf("MarkCapabilityReady: %v", err)
	}
	attemptID, _ := execution.AttemptIdentity()
	committer.allow(execution.ID, "cap", attemptID)
	go func() { _ = engineInstance.Run(ctx) }()
	if err := bus.Publish(ctx, event.New(event.CapabilityReady, execution.ID, execution.CorrelationID, "cap", event.CapabilityReadyPayload{Params: input})); err != nil {
		t.Fatalf("publish CapabilityReady: %v", err)
	}
	select {
	case <-runtime.started:
	case <-time.After(2 * time.Second):
		t.Fatal("capability did not start")
	}
	// The engine performs one immediate ownership confirmation before starting
	// the runtime. Drain that confirmation and require a subsequent heartbeat.
	select {
	case <-committer.renewals:
	default:
	}
	select {
	case <-committer.renewals:
	case <-time.After(2 * time.Second):
		t.Fatal("engine did not renew the live dispatch lease after startup")
	}
	if got := runtime.count(); got != 1 {
		t.Fatalf("invocations = %d, want 1 while lease renewal is active", got)
	}
	close(runtime.release)
}

// TestEngineCancelsInvocationWhenLeaseRenewalFails ensures a worker never
// continues executing after it can no longer prove ownership of its durable
// dispatch intent. A failed heartbeat must cancel the runtime context promptly.
func TestEngineCancelsInvocationWhenLeaseRenewalFails(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bus := event.NewBus()
	store := exec.NewMemoryStore()
	scopes := exec.NewScopeRegistry(ctx)
	runtime := newGatedRuntime()
	committer := newClaimCommitter()
	committer.renewErr = context.DeadlineExceeded
	committer.renewErrAfter = 1

	engineInstance, err := NewExecutorEngine(
		bus, singleRuntimeRegistry{runtime: runtime}, store, scopes, 2, time.Second,
		WithTransitionCommitter(committer), WithDispatchLease(60*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("New engine: %v", err)
	}
	execution, err := exec.NewExecution(claimBlueprint("cap"), core.NewID("corr_"), "inst_1", "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	if err := store.Add(ctx, execution); err != nil {
		t.Fatalf("store.Add: %v", err)
	}
	if err := execution.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("Start: %v", err)
	}
	input := execution.Params("cap")
	if err := execution.MarkCapabilityReady("cap", input); err != nil {
		t.Fatalf("MarkCapabilityReady: %v", err)
	}
	attemptID, _ := execution.AttemptIdentity()
	committer.allow(execution.ID, "cap", attemptID)
	go func() { _ = engineInstance.Run(ctx) }()
	if err := bus.Publish(ctx, event.New(event.CapabilityReady, execution.ID, execution.CorrelationID, "cap", event.CapabilityReadyPayload{Params: input})); err != nil {
		t.Fatalf("publish CapabilityReady: %v", err)
	}
	select {
	case <-runtime.started:
	case <-time.After(2 * time.Second):
		t.Fatal("capability did not start")
	}
	select {
	case err := <-runtime.cancelled:
		if err == nil {
			t.Fatal("invocation context was cancelled without an error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("invocation continued after lease renewal failed")
	}
}

func TestClaimDispatchPreservesLeaseLossCause(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	execution, err := exec.NewExecution(claimBlueprint("cap"), core.NewID("corr_"), "inst_1", "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	if err := execution.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := execution.MarkCapabilityReady("cap", map[string]any{}); err != nil {
		t.Fatalf("MarkCapabilityReady: %v", err)
	}
	attemptID, _ := execution.AttemptIdentity()
	committer := newClaimCommitter()
	committer.allow(execution.ID, "cap", attemptID)
	committer.renewErr = exec.ErrDispatchIntentLeaseLost
	engineInstance := &ExecutorEngine{
		committer:     committer,
		owner:         "engine_test",
		dispatchLease: 30 * time.Millisecond,
	}
	claimCtx, release, claimed, err := engineInstance.claimDispatch(ctx, execution, "cap", invocation{})
	if err != nil || !claimed {
		t.Fatalf("claimDispatch = claimed %v, err %v; want a claim", claimed, err)
	}
	defer release()
	select {
	case <-claimCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("claim context was not cancelled after lease loss")
	}
	if !errors.Is(context.Cause(claimCtx), errDispatchLeaseUnconfirmed) {
		t.Fatalf("claim cancellation cause = %v, want lease ownership failure", context.Cause(claimCtx))
	}
	if !errors.Is(context.Cause(claimCtx), exec.ErrDispatchIntentLeaseLost) {
		t.Fatalf("claim cancellation cause = %v, want underlying lease-loss error", context.Cause(claimCtx))
	}
}

func TestEngineDoesNotCommitLateSuccessAfterDispatchLeaseLoss(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bus := event.NewBus()
	completed, err := bus.Subscribe(event.CapabilityCompleted, 1)
	if err != nil {
		t.Fatalf("subscribe completion: %v", err)
	}
	defer completed.Close()

	store := exec.NewMemoryStore()
	scopes := exec.NewScopeRegistry(ctx)
	runtime := &lateSuccessRuntime{started: make(chan struct{}), release: make(chan struct{})}
	committer := newClaimCommitter()
	committer.renewals = make(chan struct{}, 2)
	committer.renewErr = exec.ErrDispatchIntentLeaseLost
	committer.renewErrAfter = 1
	engineInstance, err := NewExecutorEngine(
		bus, singleRuntimeRegistry{runtime: runtime}, store, scopes, 2, time.Second,
		WithTransitionCommitter(committer), WithDispatchLease(30*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("New engine: %v", err)
	}
	execution, err := exec.NewExecution(claimBlueprint("cap"), core.NewID("corr_"), "inst_1", "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	if err := store.Add(ctx, execution); err != nil {
		t.Fatalf("store.Add: %v", err)
	}
	if err := execution.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("Start: %v", err)
	}
	input := execution.Params("cap")
	if err := execution.MarkCapabilityReady("cap", input); err != nil {
		t.Fatalf("MarkCapabilityReady: %v", err)
	}
	attemptID, _ := execution.AttemptIdentity()
	committer.allow(execution.ID, "cap", attemptID)

	runDone := make(chan struct{})
	go func() {
		_ = engineInstance.Run(ctx)
		close(runDone)
	}()
	if err := bus.Publish(ctx, event.New(event.CapabilityReady, execution.ID, execution.CorrelationID, "cap", event.CapabilityReadyPayload{Params: input})); err != nil {
		t.Fatalf("publish CapabilityReady: %v", err)
	}
	select {
	case <-runtime.started:
	case <-time.After(2 * time.Second):
		t.Fatal("capability did not start")
	}
	select {
	case <-committer.renewals:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatch lease was not renewed")
	}

	// This runtime deliberately ignores cancellation and returns success only
	// after ownership has already been lost. The engine must discard that result.
	close(runtime.release)
	select {
	case got := <-completed.Events():
		t.Fatalf("late capability completion was published: %+v", got)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	select {
	case <-runDone:
	case <-time.After(2 * time.Second):
		t.Fatal("engine did not stop after cancellation")
	}
}

func TestRenewDispatchLeaseRetriesTransientFailure(t *testing.T) {
	calls := 0
	err := renewDispatchLease(context.Background(), 100*time.Millisecond, func(context.Context) error {
		calls++
		if calls == 1 {
			return context.DeadlineExceeded
		}
		return nil
	})
	if err != nil {
		t.Fatalf("renewDispatchLease: %v", err)
	}
	if calls != 2 {
		t.Fatalf("renew attempts = %d, want 2", calls)
	}
}

func TestRenewDispatchLeaseDoesNotRetryLostOwnership(t *testing.T) {
	calls := 0
	err := renewDispatchLease(context.Background(), 100*time.Millisecond, func(context.Context) error {
		calls++
		return exec.ErrDispatchIntentLeaseLost
	})
	if !errors.Is(err, exec.ErrDispatchIntentLeaseLost) {
		t.Fatalf("renewDispatchLease error = %v, want lease lost", err)
	}
	if calls != 1 {
		t.Fatalf("renew attempts = %d, want 1 for terminal ownership loss", calls)
	}
}

func TestRenewDispatchLeaseStopsInFlightRenewalOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- renewDispatchLease(ctx, time.Second, func(renewCtx context.Context) error {
			close(started)
			<-renewCtx.Done()
			return renewCtx.Err()
		})
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("renewal did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("renewDispatchLease error = %v, want context cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("in-flight renewal did not stop after parent cancellation")
	}
}


// completionConflictCommitter simulates fencing loss at the final dispatch-intent
// completion write, after capability execution has already returned.
type completionConflictCommitter struct {
	*claimCommitter
}

func (c completionConflictCommitter) CompleteDispatchIntent(context.Context, core.ID, core.ID, core.ID, string) error {
	return storage.ErrOwnerConflict
}

type ownerConflictExecutionRepository struct{}

func (ownerConflictExecutionRepository) Add(context.Context, *exec.Execution) error { return nil }
func (ownerConflictExecutionRepository) Get(context.Context, core.ID) (*exec.Execution, error) {
	return nil, storage.ErrOwnerConflict
}
func (ownerConflictExecutionRepository) Save(context.Context, *exec.Execution) error { return nil }
func (ownerConflictExecutionRepository) Delete(context.Context, core.ID) error { return nil }
func (ownerConflictExecutionRepository) List(context.Context) ([]*exec.Execution, error) {
	return nil, nil
}
func (ownerConflictExecutionRepository) ListByInstance(context.Context, core.ID) ([]*exec.Execution, error) {
	return nil, nil
}

func TestExecutionLoadOwnershipConflictNotifiesRuntime(t *testing.T) {
	conflicts := make(chan error, 1)
	engineInstance := &ExecutorEngine{
		executions: ownerConflictExecutionRepository{},
		onOwnerConflict: func(err error) { conflicts <- err },
	}
	engineInstance.executeCapability(context.Background(), event.New(event.CapabilityReady, "exec_load", "corr_load", "cap_load", event.CapabilityReadyPayload{}))
	select {
	case got := <-conflicts:
		if !errors.Is(got, storage.ErrOwnerConflict) {
			t.Fatalf("callback error = %v, want owner conflict", got)
		}
	case <-time.After(time.Second):
		t.Fatal("execution load fencing failure did not notify runtime")
	}
}

func TestClaimFailureOwnershipConflictNotifiesRuntime(t *testing.T) {
	execution, err := exec.NewExecution(claimBlueprint("cap_commit"), core.NewID("corr_"), "inst_commit", "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	if err := execution.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := execution.MarkCapabilityReady("cap_commit", map[string]any{}); err != nil {
		t.Fatalf("MarkCapabilityReady: %v", err)
	}
	conflicts := make(chan error, 1)
	bus := event.NewBus()
	defer bus.Close()
	engineInstance := &ExecutorEngine{
		bus: bus,
		onOwnerConflict: func(err error) { conflicts <- err },
	}
	engineInstance.publishClaimFailure(context.Background(), context.Background(), execution, "cap_commit", storage.ErrOwnerConflict)
	select {
	case got := <-conflicts:
		if !errors.Is(got, storage.ErrOwnerConflict) {
			t.Fatalf("callback error = %v, want owner conflict", got)
		}
	case <-time.After(time.Second):
		t.Fatal("claimed transition fencing failure did not notify runtime")
	}
}

func TestDispatchCompletionOwnershipConflictNotifiesRuntime(t *testing.T) {
	execution, err := exec.NewExecution(claimBlueprint("cap_complete"), core.NewID("corr_"), "inst_complete", "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	if err := execution.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := execution.MarkCapabilityReady("cap_complete", map[string]any{}); err != nil {
		t.Fatalf("MarkCapabilityReady: %v", err)
	}
	attemptID, _ := execution.AttemptIdentity()
	base := newClaimCommitter()
	base.allow(execution.ID, "cap_complete", attemptID)
	conflicts := make(chan error, 1)
	engineInstance := &ExecutorEngine{
		committer: completionConflictCommitter{claimCommitter: base},
		owner: "engine_test",
		onOwnerConflict: func(err error) { conflicts <- err },
	}
	_, complete, claimed, err := engineInstance.claimDispatch(context.Background(), execution, "cap_complete", invocation{})
	if err != nil || !claimed {
		t.Fatalf("claimDispatch: claimed=%v err=%v", claimed, err)
	}
	complete()
	select {
	case err := <-conflicts:
		if !errors.Is(err, storage.ErrOwnerConflict) {
			t.Fatalf("callback error = %v, want owner conflict", err)
		}
	case <-time.After(time.Second):
		t.Fatal("dispatch completion fencing failure did not notify runtime")
	}
}


// claimConflictCommitter fails before the worker acquires a dispatch intent.
type claimConflictCommitter struct {
	*claimCommitter
}

func (c claimConflictCommitter) ClaimDispatchIntent(context.Context, *exec.DispatchIntent, string, time.Duration) (*exec.DispatchIntent, bool, error) {
	return nil, false, storage.ErrOwnerConflict
}

func TestDispatchClaimOwnershipConflictNotifiesRuntime(t *testing.T) {
	execution, err := exec.NewExecution(claimBlueprint("cap_claim"), core.NewID("corr_"), "inst_claim", "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	if err := execution.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := execution.MarkCapabilityReady("cap_claim", map[string]any{}); err != nil {
		t.Fatalf("MarkCapabilityReady: %v", err)
	}
	base := newClaimCommitter()
	conflicts := make(chan error, 1)
	engineInstance := &ExecutorEngine{
		committer: claimConflictCommitter{claimCommitter: base},
		owner: "engine_test",
		onOwnerConflict: func(err error) { conflicts <- err },
	}
	_, _, claimed, err := engineInstance.claimDispatch(context.Background(), execution, "cap_claim", invocation{})
	if !errors.Is(err, storage.ErrOwnerConflict) || claimed {
		t.Fatalf("claimDispatch = claimed %v, err %v; want owner conflict without claim", claimed, err)
	}
	select {
	case got := <-conflicts:
		if !errors.Is(got, storage.ErrOwnerConflict) {
			t.Fatalf("callback error = %v, want owner conflict", got)
		}
	case <-time.After(time.Second):
		t.Fatal("claim fencing failure did not notify runtime")
	}
}

func TestDispatchRenewalOwnershipConflictNotifiesRuntime(t *testing.T) {
	execution, err := exec.NewExecution(claimBlueprint("cap_renew"), core.NewID("corr_"), "inst_renew", "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	if err := execution.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := execution.MarkCapabilityReady("cap_renew", map[string]any{}); err != nil {
		t.Fatalf("MarkCapabilityReady: %v", err)
	}
	attemptID, _ := execution.AttemptIdentity()
	committer := newClaimCommitter()
	committer.allow(execution.ID, "cap_renew", attemptID)
	committer.renewErr = storage.ErrOwnerConflict
	conflicts := make(chan error, 1)
	engineInstance := &ExecutorEngine{
		committer: committer,
		owner: "engine_test",
		dispatchLease: 30 * time.Millisecond,
		onOwnerConflict: func(err error) { conflicts <- err },
	}
	claimCtx, release, claimed, err := engineInstance.claimDispatch(context.Background(), execution, "cap_renew", invocation{})
	if err != nil || !claimed {
		t.Fatalf("claimDispatch: claimed=%v err=%v", claimed, err)
	}
	defer release()
	select {
	case got := <-conflicts:
		if !errors.Is(got, storage.ErrOwnerConflict) {
			t.Fatalf("callback error = %v, want owner conflict", got)
		}
	case <-time.After(time.Second):
		t.Fatal("renewal fencing failure did not notify runtime")
	}
	select {
	case <-claimCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("claim context was not cancelled after ownership conflict")
	}
}
