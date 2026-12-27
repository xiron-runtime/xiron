package execution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	shared "github.com/xiron-runtime/xiron/shared/types/core"
)

// newStoredWaitExecution returns a store and a running execution with one
// capability already committed at revision 1.
func newStoredWaitExecution(t *testing.T, capabilityID shared.ID) (*ExecutionStore, *Execution, storage.Store) {
	t.Helper()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	exec := newWaitExecution(t, capabilityID)
	if err := store.Add(context.Background(), exec); err != nil {
		t.Fatalf("Add: %v", err)
	}
	return store, exec, raw
}

func durableRevision(t *testing.T, store *ExecutionStore, id shared.ID) uint64 {
	t.Helper()
	key, err := store.key(id)
	if err != nil {
		t.Fatalf("execution key: %v", err)
	}
	data, err := store.store.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("read durable execution: %v", err)
	}
	var record struct {
		Revision uint64 `json:"revision"`
	}
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("decode durable revision: %v", err)
	}
	return record.Revision
}

func waitTimerFixture(t *testing.T, exec *Execution, capabilityID, attemptID shared.ID, dueAt time.Time, payload []byte) (string, WaitTimerWrite) {
	t.Helper()
	key, err := WaitTimerKey(exec.ID, capabilityID, attemptID)
	if err != nil {
		t.Fatalf("WaitTimerKey: %v", err)
	}
	return key, WaitTimerWrite{Key: key, DueAt: dueAt, Data: payload}
}

func TestSaveWaitTransitionFencesDispatchClaimInSameTransaction(t *testing.T) {
	ctx := context.Background()
	store, execution, _ := newStoredWaitExecution(t, "cap_a")
	capabilityID := shared.ID("cap_a")
	attemptID, _ := execution.AttemptIdentity()
	intent := NewDispatchIntent(execution.ID, capabilityID, attemptID)
	if err := store.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatalf("EnqueueDispatchIntent: %v", err)
	}
	if _, won, err := store.ClaimDispatchIntent(ctx, intent, "worker-a", time.Minute); err != nil || !won {
		t.Fatalf("ClaimDispatchIntent: won=%v err=%v", won, err)
	}
	makeRunning(t, execution, capabilityID)
	nextAttempt := time.Now().UTC().Add(time.Minute)
	if err := execution.BeginRetryWait(capabilityID, nextAttempt); err != nil {
		t.Fatalf("BeginRetryWait: %v", err)
	}
	before := durableRevision(t, store, execution.ID)
	wrongClaim := WithDispatchClaimIdentity(ctx, DispatchClaimIdentity{
		ExecutionID: execution.ID, CapabilityID: capabilityID, AttemptID: attemptID, ClaimOwner: "worker-b",
	})
	_, err := store.SaveWaitTransition(wrongClaim, WaitTransitionRequest{Execution: execution})
	if !errors.Is(err, ErrDispatchIntentLeaseLost) {
		t.Fatalf("wrong-owner wait commit error = %v, want ErrDispatchIntentLeaseLost", err)
	}
	if got := durableRevision(t, store, execution.ID); got != before {
		t.Fatalf("wrong-owner wait commit changed durable revision to %d, want %d", got, before)
	}
	validClaim := WithDispatchClaimIdentity(ctx, DispatchClaimIdentity{
		ExecutionID: execution.ID, CapabilityID: capabilityID, AttemptID: attemptID, ClaimOwner: "worker-a",
	})
	result, err := store.SaveWaitTransition(validClaim, WaitTransitionRequest{Execution: execution})
	if err != nil {
		t.Fatalf("valid claimed wait commit: %v", err)
	}
	if result.Revision != before+1 || durableRevision(t, store, execution.ID) != before+1 {
		t.Fatalf("valid claimed wait revision = result %d, durable %d; want %d", result.Revision, durableRevision(t, store, execution.ID), before+1)
	}
}

func TestSaveClaimedTransitionFencesExactDispatchOwner(t *testing.T) {
	ctx := context.Background()
	store, execution, raw := newStoredWaitExecution(t, "cap_a")
	capabilityID := shared.ID("cap_a")
	attemptID, _ := execution.AttemptIdentity()
	intent := NewDispatchIntent(execution.ID, capabilityID, attemptID)
	if err := store.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatalf("EnqueueDispatchIntent: %v", err)
	}
	if _, won, err := store.ClaimDispatchIntent(ctx, intent, "worker-a", time.Minute); err != nil || !won {
		t.Fatalf("ClaimDispatchIntent: won=%v err=%v", won, err)
	}
	before := durableRevision(t, store, execution.ID)
	if err := store.SaveClaimedTransition(ctx, execution, capabilityID, attemptID, "worker-b", "", 0); !errors.Is(err, ErrDispatchIntentLeaseLost) {
		t.Fatalf("wrong-owner commit error = %v, want ErrDispatchIntentLeaseLost", err)
	}
	if got := durableRevision(t, store, execution.ID); got != before {
		t.Fatalf("wrong-owner commit changed durable revision to %d, want %d", got, before)
	}
	if err := store.SaveClaimedTransition(ctx, execution, capabilityID, attemptID, "worker-a", "", 0); err != nil {
		t.Fatalf("valid claimed transition: %v", err)
	}
	if got := durableRevision(t, store, execution.ID); got != before+1 {
		t.Fatalf("valid claimed transition revision = %d, want %d", got, before+1)
	}
	if _, err := raw.Get(ctx, mustDispatchIntentKey(t, execution.ID, capabilityID, attemptID)); err != nil {
		t.Fatalf("claim intent disappeared after transition: %v", err)
	}
}

func TestSaveClaimedTerminalTransitionClearsReadyDispatchIndex(t *testing.T) {
	ctx := context.Background()
	store, execution, _ := newStoredWaitExecution(t, "cap_a")
	attemptID, _ := execution.AttemptIdentity()
	claimed := NewDispatchIntent(execution.ID, shared.ID("cap_a"), attemptID)
	ready := NewDispatchIntent(execution.ID, shared.ID("cap_b"), shared.NewID("attempt_"))
	if err := store.EnqueueDispatchIntent(ctx, claimed); err != nil {
		t.Fatalf("enqueue claimed intent: %v", err)
	}
	if err := store.EnqueueDispatchIntent(ctx, ready); err != nil {
		t.Fatalf("enqueue ready intent: %v", err)
	}
	if _, won, err := store.ClaimDispatchIntent(ctx, claimed, "worker-a", time.Minute); err != nil || !won {
		t.Fatalf("claim dispatch intent: won=%v err=%v", won, err)
	}
	makeRunning(t, execution, shared.ID("cap_a"))
	if !execution.MarkCompleted() {
		t.Fatal("MarkCompleted returned false")
	}
	if err := store.SaveClaimedTransition(ctx, execution, shared.ID("cap_a"), attemptID, "worker-a", "", 0); err != nil {
		t.Fatalf("SaveClaimedTransition: %v", err)
	}
	claimedReady, err := store.ClaimReadyDispatchIntents(ctx, execution.InstanceID, "worker-b", time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimReadyDispatchIntents: %v", err)
	}
	if len(claimedReady) != 0 {
		t.Fatalf("terminal execution exposed %d ready dispatch intents: %+v", len(claimedReady), claimedReady)
	}
}

func TestSaveClaimedTerminalTransitionClearsWaitTimersAndDueIndexes(t *testing.T) {
	ctx := context.Background()
	store, execution, raw := newStoredWaitExecution(t, "cap_a")
	capabilityID := shared.ID("cap_a")
	attemptID, _ := execution.AttemptIdentity()
	intent := NewDispatchIntent(execution.ID, capabilityID, attemptID)
	if err := store.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatalf("EnqueueDispatchIntent: %v", err)
	}
	if _, won, err := store.ClaimDispatchIntent(ctx, intent, "worker-a", time.Minute); err != nil || !won {
		t.Fatalf("ClaimDispatchIntent: won=%v err=%v", won, err)
	}
	makeRunning(t, execution, capabilityID)
	dueAt := time.Now().UTC().Add(time.Hour)
	timerAttempt := shared.NewID("attempt_")
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: execution.ID, CapabilityID: capabilityID, AttemptID: timerAttempt,
	})
	if err != nil {
		t.Fatalf("EncodeWaitTimer: %v", err)
	}
	timerKey, timerWrite := waitTimerFixture(t, execution, capabilityID, timerAttempt, dueAt, payload)
	if _, err := store.SaveWaitTransition(ctx, WaitTransitionRequest{
		Execution: execution, Effects: WaitEffects{PutTimers: []WaitTimerWrite{timerWrite}},
	}); err != nil {
		t.Fatalf("persist timer: %v", err)
	}
	if !execution.MarkCompleted() {
		t.Fatal("MarkCompleted returned false")
	}
	if err := store.SaveClaimedTransition(ctx, execution, capabilityID, attemptID, "worker-a", "", 0); err != nil {
		t.Fatalf("SaveClaimedTransition: %v", err)
	}
	if keys, err := raw.ListTimers(ctx, "timers/"+string(execution.ID)+"/"); err != nil || len(keys) != 0 {
		t.Fatalf("terminal claimed transition retained timers %v, err=%v", keys, err)
	}
	lookup, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Get(ctx, lookup); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("terminal claimed transition retained due lookup %s: %v", lookup, err)
	}
}

// TestSaveTerminalExecutionClearsReadyDispatchIndex covers callers that persist
// terminal snapshots through the generic repository Save method rather than a
// composite scheduler transition. The ready index must have the same terminal
// execution invariant regardless of which durable write API is used.
func TestSaveTerminalExecutionClearsReadyDispatchIndex(t *testing.T) {
	ctx := context.Background()
	store, execution, _ := newStoredWaitExecution(t, "cap_a")
	attemptID, _ := execution.AttemptIdentity()
	claimed := NewDispatchIntent(execution.ID, shared.ID("cap_a"), attemptID)
	ready := NewDispatchIntent(execution.ID, shared.ID("cap_b"), shared.NewID("attempt_"))
	if err := store.EnqueueDispatchIntent(ctx, claimed); err != nil {
		t.Fatalf("enqueue claimed intent: %v", err)
	}
	if err := store.EnqueueDispatchIntent(ctx, ready); err != nil {
		t.Fatalf("enqueue ready intent: %v", err)
	}
	makeRunning(t, execution, shared.ID("cap_a"))
	dueAt := time.Now().UTC().Add(time.Hour)
	attempt := shared.NewID("attempt_")
	payload, err := EncodeWaitTimer(WaitTimerPayload{ExecutionID: execution.ID, CapabilityID: shared.ID("cap_a"), AttemptID: attempt})
	if err != nil {
		t.Fatalf("EncodeWaitTimer: %v", err)
	}
	timerKey, timerWrite := waitTimerFixture(t, execution, shared.ID("cap_a"), attempt, dueAt, payload)
	if _, err := store.SaveWaitTransition(ctx, WaitTransitionRequest{Execution: execution, Effects: WaitEffects{PutTimers: []WaitTimerWrite{timerWrite}}}); err != nil {
		t.Fatalf("persist timer before generic terminal Save: %v", err)
	}
	if !execution.MarkCompleted() {
		t.Fatal("MarkCompleted returned false")
	}
	if err := store.Save(ctx, execution); err != nil {
		t.Fatalf("Save terminal execution: %v", err)
	}
	claimedReady, err := store.ClaimReadyDispatchIntents(ctx, execution.InstanceID, "worker-b", time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimReadyDispatchIntents: %v", err)
	}
	if len(claimedReady) != 0 {
		t.Fatalf("terminal execution exposed %d ready dispatch intents: %+v", len(claimedReady), claimedReady)
	}
	if _, err := store.store.Get(ctx, mustDispatchIntentKey(t, execution.ID, shared.ID("cap_b"), ready.AttemptID)); err != nil {
		t.Fatalf("terminal cleanup deleted the retained intent record: %v", err)
	}
	if keys, err := store.store.ListTimers(ctx, "timers/"+string(execution.ID)+"/"); err != nil {
		t.Fatalf("ListTimers: %v", err)
	} else if len(keys) != 0 {
		t.Fatalf("generic terminal Save retained wait timers: %v", keys)
	}
	lookup, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatalf("WaitDueLookupKey: %v", err)
	}
	if _, err := store.store.Get(ctx, lookup); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("generic terminal Save retained due lookup %s: %v", lookup, err)
	}
}

func mustDispatchIntentKey(t *testing.T, executionID, capabilityID, attemptID shared.ID) string {
	t.Helper()
	key, err := dispatchIntentKey(executionID, capabilityID, attemptID)
	if err != nil {
		t.Fatalf("dispatchIntentKey: %v", err)
	}
	return key
}

func TestClaimReadyDispatchIntentsRepairsOrphanedRecords(t *testing.T) {
	ctx := context.Background()
	store, exec, raw := newStoredWaitExecution(t, shared.ID("cap_a"))
	attempt := shared.NewID("attempt_")
	intent := NewDispatchIntent(exec.ID, shared.ID("cap_a"), attempt)
	if err := store.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatalf("EnqueueDispatchIntent: %v", err)
	}
	intentKey := mustDispatchIntentKey(t, exec.ID, intent.CapabilityID, intent.AttemptID)
	readyKey, err := dispatchReadyKey(exec.ID, intent.CapabilityID, intent.AttemptID)
	if err != nil {
		t.Fatalf("dispatchReadyKey: %v", err)
	}

	// Simulate a legacy/incomplete deletion that removed the snapshot but left
	// the execution-owned dispatch records behind.
	executionKey, err := store.key(exec.ID)
	if err != nil {
		t.Fatalf("execution key: %v", err)
	}
	if err := raw.Delete(ctx, executionKey); err != nil {
		t.Fatalf("delete execution snapshot: %v", err)
	}
	claimed, err := store.ClaimReadyDispatchIntents(ctx, exec.InstanceID, "worker-a", time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimReadyDispatchIntents for orphan: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("claimed orphaned dispatch intents: %+v", claimed)
	}
	if _, err := raw.Get(ctx, intentKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("orphaned intent remains: %v", err)
	}
	if _, err := raw.Get(ctx, readyKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("orphaned ready index remains: %v", err)
	}
}

func TestClaimReadyDispatchIntentsRemovesDanglingReadyIndex(t *testing.T) {
	ctx := context.Background()
	store, exec, raw := newStoredWaitExecution(t, shared.ID("cap_a"))
	attempt := shared.NewID("attempt_")
	intent := NewDispatchIntent(exec.ID, shared.ID("cap_a"), attempt)
	if err := store.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatalf("EnqueueDispatchIntent: %v", err)
	}
	intentKey := mustDispatchIntentKey(t, exec.ID, intent.CapabilityID, intent.AttemptID)
	readyKey, err := dispatchReadyKey(exec.ID, intent.CapabilityID, intent.AttemptID)
	if err != nil {
		t.Fatalf("dispatchReadyKey: %v", err)
	}
	if err := raw.Delete(ctx, intentKey); err != nil {
		t.Fatalf("delete intent record: %v", err)
	}
	claimed, err := store.ClaimReadyDispatchIntents(ctx, exec.InstanceID, "worker-a", time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimReadyDispatchIntents for dangling index: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("claimed dangling ready index: %+v", claimed)
	}
	if _, err := raw.Get(ctx, readyKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("dangling ready index remains: %v", err)
	}
}

func TestClaimReadyDispatchIntentsRemovesTerminalReadyIndexButRetainsIntent(t *testing.T) {
	ctx := context.Background()
	store, exec, raw := newStoredWaitExecution(t, shared.ID("cap_a"))
	attempt := shared.NewID("attempt_")
	intent := NewDispatchIntent(exec.ID, shared.ID("cap_a"), attempt)
	if err := store.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatalf("EnqueueDispatchIntent: %v", err)
	}
	makeRunning(t, exec, shared.ID("cap_a"))
	if !exec.MarkCancelled(errors.New("test terminal cleanup")) {
		t.Fatal("MarkCancelled returned false")
	}
	if err := store.Save(ctx, exec); err != nil {
		t.Fatalf("Save terminal execution: %v", err)
	}
	// Recreate a stale ready entry to exercise repair of pre-existing state.
	intentKey := mustDispatchIntentKey(t, exec.ID, intent.CapabilityID, intent.AttemptID)
	readyKey, err := dispatchReadyKey(exec.ID, intent.CapabilityID, intent.AttemptID)
	if err != nil {
		t.Fatalf("dispatchReadyKey: %v", err)
	}
	if err := raw.Put(ctx, readyKey, []byte(intentKey)); err != nil {
		t.Fatalf("restore stale legacy ready index: %v", err)
	}
	scopedKey, err := dispatchReadyInstanceKey(exec.InstanceID, exec.ID, intent.CapabilityID, intent.AttemptID)
	if err != nil {
		t.Fatalf("dispatchReadyInstanceKey: %v", err)
	}
	if err := raw.Put(ctx, scopedKey, []byte(intentKey)); err != nil {
		t.Fatalf("restore stale instance ready index: %v", err)
	}
	claimed, err := store.ClaimReadyDispatchIntents(ctx, exec.InstanceID, "worker-a", time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimReadyDispatchIntents for terminal execution: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("claimed terminal dispatch intent: %+v", claimed)
	}
	if _, err := raw.Get(ctx, readyKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("terminal legacy ready index remains: %v", err)
	}
	if _, err := raw.Get(ctx, scopedKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("terminal instance ready index remains: %v", err)
	}
	if _, err := raw.Get(ctx, mustDispatchIntentKey(t, exec.ID, intent.CapabilityID, intent.AttemptID)); err != nil {
		t.Fatalf("terminal intent was not retained: %v", err)
	}
}

func TestDeleteExecutionClearsDispatchAndWaitIndexes(t *testing.T) {
	ctx := context.Background()
	store, exec, raw := newStoredWaitExecution(t, shared.ID("cap_a"))
	attempt := shared.NewID("attempt_")
	intent := NewDispatchIntent(exec.ID, shared.ID("cap_a"), attempt)
	if err := store.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatalf("EnqueueDispatchIntent: %v", err)
	}
	// Populate enough dispatch intents to cross multiple bounded cleanup pages.
	for i := 0; i < 300; i++ {
		bulk := NewDispatchIntent(exec.ID, shared.ID(fmt.Sprintf("cap_bulk_%03d", i)), shared.ID(fmt.Sprintf("attempt_bulk_%03d", i)))
		if err := store.EnqueueDispatchIntent(ctx, bulk); err != nil {
			t.Fatalf("EnqueueDispatchIntent bulk %d: %v", i, err)
		}
	}
	dueAt := time.Now().UTC().Add(time.Hour)
	payload, err := EncodeWaitTimer(WaitTimerPayload{ExecutionID: exec.ID, CapabilityID: shared.ID("cap_a"), AttemptID: attempt})
	if err != nil {
		t.Fatalf("EncodeWaitTimer: %v", err)
	}
	timerKey, write := waitTimerFixture(t, exec, shared.ID("cap_a"), attempt, dueAt, payload)
	if _, err := store.SaveWaitTransition(ctx, WaitTransitionRequest{Execution: exec, Effects: WaitEffects{PutTimers: []WaitTimerWrite{write}}}); err != nil {
		t.Fatalf("persist wait timer: %v", err)
	}
	if err := store.Delete(ctx, exec.ID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	intentPrefix, err := storage.Prefix(dispatchIntentNamespace, string(exec.ID))
	if err != nil {
		t.Fatalf("dispatch intent prefix: %v", err)
	}
	if keys, err := raw.List(ctx, intentPrefix); err != nil {
		t.Fatalf("List dispatch intents: %v", err)
	} else if len(keys) != 0 {
		t.Fatalf("deleted execution retained dispatch intents: %d", len(keys))
	}
	readyPrefix, err := storage.Prefix(dispatchReadyNamespace, string(exec.ID))
	if err != nil {
		t.Fatalf("dispatch ready prefix: %v", err)
	}
	if keys, err := raw.List(ctx, readyPrefix); err != nil {
		t.Fatalf("List dispatch ready indexes: %v", err)
	} else if len(keys) != 0 {
		t.Fatalf("deleted execution retained dispatch ready indexes: %d", len(keys))
	}
	if keys, err := raw.ListTimers(ctx, "timers/"+string(exec.ID)+"/"); err != nil {
		t.Fatalf("ListTimers: %v", err)
	} else if len(keys) != 0 {
		t.Fatalf("deleted execution retained timers: %v", keys)
	}
	lookup, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatalf("WaitDueLookupKey: %v", err)
	}
	if _, err := raw.Get(ctx, lookup); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("deleted execution retained due lookup %s: %v", lookup, err)
	}
	intentKey := mustDispatchIntentKey(t, exec.ID, shared.ID("cap_a"), attempt)
	if _, err := raw.Get(ctx, intentKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("deleted execution retained dispatch intent %s: %v", intentKey, err)
	}
}

func TestSaveTerminalWaitTransitionClearsAllWaitTimersAndDueIndexes(t *testing.T) {
	ctx := context.Background()
	capabilityID := shared.ID("cap_a")
	attemptID := shared.NewID("attempt_")
	store, exec, raw := newStoredWaitExecution(t, capabilityID)
	makeRunning(t, exec, capabilityID)
	dueAt := time.Now().UTC().Add(time.Hour)
	if err := exec.EnterWait(capabilityID, signalWaitSpec(&dueAt, WaitDeadlinePolicyFail)); err != nil {
		t.Fatalf("EnterWait: %v", err)
	}
	payload, err := EncodeWaitTimer(WaitTimerPayload{ExecutionID: exec.ID, CapabilityID: capabilityID, AttemptID: attemptID})
	if err != nil {
		t.Fatalf("EncodeWaitTimer: %v", err)
	}
	keyA, writeA := waitTimerFixture(t, exec, capabilityID, attemptID, dueAt, payload)
	keyB, writeB := waitTimerFixture(t, exec, shared.ID("cap_b"), shared.NewID("attempt_"), dueAt.Add(time.Minute), payload)
	writes := []WaitTimerWrite{writeA, writeB}
	timerKeys := []string{keyA, keyB}
	// Exercise several cleanup pages, including a partially filled final page.
	for i := 0; i < 300; i++ {
		capID := shared.ID(fmt.Sprintf("cap_bulk_%03d", i))
		attempt := shared.ID(fmt.Sprintf("attempt_bulk_%03d", i))
		timerPayload, err := EncodeWaitTimer(WaitTimerPayload{
			ExecutionID: exec.ID, CapabilityID: capID, AttemptID: attempt, InstanceID: exec.InstanceID,
		})
		if err != nil {
			t.Fatalf("EncodeWaitTimer bulk %d: %v", i, err)
		}
		key, write := waitTimerFixture(t, exec, capID, attempt, dueAt.Add(time.Duration(i+2)*time.Second), timerPayload)
		timerKeys = append(timerKeys, key)
		writes = append(writes, write)
	}
	if _, err := store.SaveWaitTransition(ctx, WaitTransitionRequest{Execution: exec, Effects: WaitEffects{PutTimers: writes}}); err != nil {
		t.Fatalf("persist wait timers: %v", err)
	}
	if !exec.MarkCancelled(errors.New("test terminal cleanup")) {
		t.Fatal("MarkCancelled returned false")
	}
	if _, err := store.SaveWaitTransition(ctx, WaitTransitionRequest{Execution: exec}); err != nil {
		t.Fatalf("persist terminal transition: %v", err)
	}
	keys, err := raw.ListTimers(ctx, "timers/"+string(exec.ID)+"/")
	if err != nil {
		t.Fatalf("ListTimers: %v", err)
	}
	if len(keys) != 0 {
		t.Fatalf("terminal execution retained timers: %v", keys)
	}
	for _, key := range timerKeys {
		lookup, err := storage.WaitDueLookupKey(key)
		if err != nil {
			t.Fatalf("WaitDueLookupKey: %v", err)
		}
		if _, err := raw.Get(ctx, lookup); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("terminal execution retained due lookup %s: %v", lookup, err)
		}
	}
}

func TestSaveWaitTransitionCommitsAllEffects(t *testing.T) {
	ctx := context.Background()
	capabilityID := shared.ID("cap_a")
	attemptID := shared.NewID("attempt_")
	store, exec, raw := newStoredWaitExecution(t, capabilityID)
	makeRunning(t, exec, capabilityID)

	until := time.Now().UTC().Add(time.Hour)
	if err := exec.EnterWait(capabilityID, signalWaitSpec(&until, WaitDeadlinePolicyFail)); err != nil {
		t.Fatalf("EnterWait: %v", err)
	}
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID:  exec.ID,
		CapabilityID: capabilityID,
		WaitType:     WaitTypeSignal,
		AttemptID:    attemptID,
		InstanceID:   exec.InstanceID,
	})
	if err != nil {
		t.Fatalf("EncodeWaitTimer: %v", err)
	}
	timerKey, timerWrite := waitTimerFixture(t, exec, capabilityID, attemptID, until, payload)
	delivery, err := NewSignalDelivery(exec.ID, capabilityID, "del_1", "approval", "", map[string]any{"ok": true})
	if err != nil {
		t.Fatalf("NewSignalDelivery: %v", err)
	}
	intent := NewDispatchIntent(exec.ID, capabilityID, attemptID)

	result, err := store.SaveWaitTransition(ctx, WaitTransitionRequest{
		Execution: exec,
		Effects: WaitEffects{
			PutTimers: []WaitTimerWrite{timerWrite},
			Delivery:  delivery,
			Intents:   []*DispatchIntent{intent},
		},
	})
	if err != nil {
		t.Fatalf("SaveWaitTransition: %v", err)
	}
	if result.Replay {
		t.Fatal("first delivery reported as a replay")
	}
	if result.Revision != 2 || exec.Revision() != 2 || durableRevision(t, store, exec.ID) != 2 {
		t.Fatalf("revision = result %d, memory %d, durable %d; want 2", result.Revision, exec.Revision(), durableRevision(t, store, exec.ID))
	}
	if result.Delivery == nil || result.Delivery.DeliveryID != "del_1" {
		t.Fatalf("result delivery = %+v, want del_1", result.Delivery)
	}
	if intent.CreatedAt.IsZero() {
		t.Fatal("committed intent was not assigned a creation time")
	}

	storedTimer, err := raw.GetTimer(ctx, timerKey)
	if err != nil || string(storedTimer) != string(payload) {
		t.Fatalf("stored timer = %q, %v; want %q", storedTimer, err, payload)
	}
	deliveryKey, err := SignalDeliveryKey(exec.ID, "del_1")
	if err != nil {
		t.Fatalf("SignalDeliveryKey: %v", err)
	}
	storedDelivery, err := raw.Get(ctx, deliveryKey)
	if err != nil {
		t.Fatalf("read delivery: %v", err)
	}
	var decoded SignalDelivery
	if err := json.Unmarshal(storedDelivery, &decoded); err != nil {
		t.Fatalf("decode delivery: %v", err)
	}
	if decoded.CapabilityID != capabilityID || decoded.Status != SignalDeliveryAccepted {
		t.Fatalf("decoded delivery = %+v", decoded)
	}
	intentKey, err := dispatchIntentKey(exec.ID, capabilityID, attemptID)
	if err != nil {
		t.Fatalf("dispatchIntentKey: %v", err)
	}
	if _, err := raw.Get(ctx, intentKey); err != nil {
		t.Fatalf("read dispatch intent: %v", err)
	}
}

// failPutTimerTx fails every main-KV Put inside a real timer transaction so a
// later effect can be forced to abort after a timer write has already happened.
type failPutTimerTx struct {
	storage.TimerTx
}

func (tx *failPutTimerTx) Put(context.Context, string, []byte) error { return errInjected }

type failPutTimerStore struct {
	storage.Store
}

func (s *failPutTimerStore) WithTimer(ctx context.Context, fn func(storage.TimerTx) error) error {
	return s.Store.WithTimer(ctx, func(tx storage.TimerTx) error {
		return fn(&failPutTimerTx{TimerTx: tx})
	})
}

func TestSaveWaitTransitionCommitFailureLeavesNoPartialState(t *testing.T) {
	ctx := context.Background()
	capabilityID := shared.ID("cap_a")
	attemptID := shared.NewID("attempt_")
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(&failPutTimerStore{Store: raw})
	exec := newWaitExecution(t, capabilityID)
	if err := store.Add(ctx, exec); err != nil {
		t.Fatalf("Add: %v", err)
	}

	payload, err := EncodeWaitTimer(WaitTimerPayload{ExecutionID: exec.ID, CapabilityID: capabilityID, AttemptID: attemptID})
	if err != nil {
		t.Fatalf("EncodeWaitTimer: %v", err)
	}
	_, timerWrite := waitTimerFixture(t, exec, capabilityID, attemptID, time.Now().UTC().Add(time.Hour), payload)
	delivery, err := NewSignalDelivery(exec.ID, capabilityID, "del_fail", "approval", "", map[string]any{"ok": true})
	if err != nil {
		t.Fatalf("NewSignalDelivery: %v", err)
	}
	intent := NewDispatchIntent(exec.ID, capabilityID, attemptID)

	_, err = store.SaveWaitTransition(ctx, WaitTransitionRequest{
		Execution: exec,
		Effects: WaitEffects{
			PutTimers: []WaitTimerWrite{timerWrite},
			Delivery:  delivery,
			Intents:   []*DispatchIntent{intent},
		},
	})
	if !errors.Is(err, errInjected) {
		t.Fatalf("SaveWaitTransition error = %v, want injected failure", err)
	}
	if exec.Revision() != 1 || durableRevision(t, store, exec.ID) != 1 {
		t.Fatalf("revision after failed commit = memory %d, durable %d; want 1", exec.Revision(), durableRevision(t, store, exec.ID))
	}
	if _, err := raw.GetTimer(ctx, timerWrite.Key); !errors.Is(err, storage.ErrTimerNotFound) {
		t.Fatalf("failed commit left a timer: %v", err)
	}
	deliveryKey, err := SignalDeliveryKey(exec.ID, "del_fail")
	if err != nil {
		t.Fatalf("SignalDeliveryKey: %v", err)
	}
	if _, err := raw.Get(ctx, deliveryKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("failed commit left a delivery: %v", err)
	}
	intentKey, err := dispatchIntentKey(exec.ID, capabilityID, attemptID)
	if err != nil {
		t.Fatalf("dispatchIntentKey: %v", err)
	}
	if _, err := raw.Get(ctx, intentKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("failed commit left a dispatch intent: %v", err)
	}
	if !intent.CreatedAt.IsZero() {
		t.Fatalf("failed commit mutated caller intent: %v", intent.CreatedAt)
	}
}

func TestSaveWaitTransitionDuplicateDeliveryIsIdempotent(t *testing.T) {
	ctx := context.Background()
	capabilityID := shared.ID("cap_a")
	firstAttempt := shared.NewID("attempt_")
	store, exec, raw := newStoredWaitExecution(t, capabilityID)

	firstDelivery, err := NewSignalDelivery(exec.ID, capabilityID, "del_1", "approval", "", map[string]any{"v": 1})
	if err != nil {
		t.Fatalf("NewSignalDelivery: %v", err)
	}
	firstPayload, err := EncodeWaitTimer(WaitTimerPayload{ExecutionID: exec.ID, CapabilityID: capabilityID, AttemptID: firstAttempt})
	if err != nil {
		t.Fatalf("EncodeWaitTimer: %v", err)
	}
	_, firstTimer := waitTimerFixture(t, exec, capabilityID, firstAttempt, time.Now().UTC().Add(time.Hour), firstPayload)
	if _, err := store.SaveWaitTransition(ctx, WaitTransitionRequest{
		Execution: exec,
		Effects: WaitEffects{
			PutTimers: []WaitTimerWrite{firstTimer},
			Delivery:  firstDelivery,
			Intents:   []*DispatchIntent{NewDispatchIntent(exec.ID, capabilityID, firstAttempt)},
		},
	}); err != nil {
		t.Fatalf("first SaveWaitTransition: %v", err)
	}

	secondAttempt := shared.NewID("attempt_")
	secondPayload, err := EncodeWaitTimer(WaitTimerPayload{ExecutionID: exec.ID, CapabilityID: capabilityID, AttemptID: secondAttempt})
	if err != nil {
		t.Fatalf("EncodeWaitTimer: %v", err)
	}
	_, secondTimer := waitTimerFixture(t, exec, capabilityID, secondAttempt, time.Now().UTC().Add(time.Hour), secondPayload)
	secondIntent := NewDispatchIntent(exec.ID, capabilityID, secondAttempt)
	replayDelivery, err := NewSignalDelivery(exec.ID, capabilityID, "del_1", "approval", "", map[string]any{"v": 1})
	if err != nil {
		t.Fatalf("NewSignalDelivery: %v", err)
	}
	replay, err := store.SaveWaitTransition(ctx, WaitTransitionRequest{
		Execution: exec,
		Effects: WaitEffects{
			PutTimers: []WaitTimerWrite{secondTimer},
			Delivery:  replayDelivery,
			Intents:   []*DispatchIntent{secondIntent},
		},
	})
	if err != nil {
		t.Fatalf("replay SaveWaitTransition: %v", err)
	}
	if !replay.Replay || replay.Delivery == nil || replay.Delivery.DeliveryID != "del_1" {
		t.Fatalf("replay result = %+v, want original delivery", replay)
	}
	if replay.Revision != 0 || exec.Revision() != 2 || durableRevision(t, store, exec.ID) != 2 {
		t.Fatalf("replay changed revision: result %d, memory %d, durable %d", replay.Revision, exec.Revision(), durableRevision(t, store, exec.ID))
	}
	if _, err := raw.GetTimer(ctx, secondTimer.Key); !errors.Is(err, storage.ErrTimerNotFound) {
		t.Fatalf("replay wrote a second timer: %v", err)
	}
	if !secondIntent.CreatedAt.IsZero() {
		t.Fatalf("replay mutated caller intent: %v", secondIntent.CreatedAt)
	}
	secondIntentKey, err := dispatchIntentKey(exec.ID, capabilityID, secondAttempt)
	if err != nil {
		t.Fatalf("dispatchIntentKey: %v", err)
	}
	if _, err := raw.Get(ctx, secondIntentKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("replay wrote a second intent: %v", err)
	}

	conflictDelivery, err := NewSignalDelivery(exec.ID, capabilityID, "del_1", "approval", "", map[string]any{"v": 2})
	if err != nil {
		t.Fatalf("NewSignalDelivery: %v", err)
	}
	_, err = store.SaveWaitTransition(ctx, WaitTransitionRequest{
		Execution: exec,
		Effects:   WaitEffects{Delivery: conflictDelivery},
	})
	if !errors.Is(err, ErrSignalDeliveryConflict) {
		t.Fatalf("conflicting payload error = %v, want ErrSignalDeliveryConflict", err)
	}
}

func TestSaveWaitTransitionTimerDeleteFailureModes(t *testing.T) {
	ctx := context.Background()
	capabilityID := shared.ID("cap_a")
	attemptID := shared.NewID("attempt_")

	t.Run("required missing timer", func(t *testing.T) {
		store, exec, _ := newStoredWaitExecution(t, capabilityID)
		_, err := store.SaveWaitTransition(ctx, WaitTransitionRequest{
			Execution: exec,
			Effects: WaitEffects{DeleteTimers: []WaitTimerDelete{{
				Key: "timers/missing", RequireExisting: true,
			}}},
		})
		if !errors.Is(err, ErrWaitTimerMissing) {
			t.Fatalf("error = %v, want ErrWaitTimerMissing", err)
		}
		if exec.Revision() != 1 || durableRevision(t, store, exec.ID) != 1 {
			t.Fatalf("failed commit changed revision: memory %d, durable %d", exec.Revision(), durableRevision(t, store, exec.ID))
		}
	})

	t.Run("optional missing timer", func(t *testing.T) {
		store, exec, _ := newStoredWaitExecution(t, capabilityID)
		result, err := store.SaveWaitTransition(ctx, WaitTransitionRequest{
			Execution: exec,
			Effects: WaitEffects{DeleteTimers: []WaitTimerDelete{{
				Key: "timers/missing",
			}}},
		})
		if err != nil || result.Revision != 2 {
			t.Fatalf("SaveWaitTransition = %+v, %v; want revision 2", result, err)
		}
	})

	t.Run("fenced delete reports lease loss", func(t *testing.T) {
		store, exec, raw := newStoredWaitExecution(t, capabilityID)
		key, err := WaitTimerKey(exec.ID, capabilityID, attemptID)
		if err != nil {
			t.Fatalf("WaitTimerKey: %v", err)
		}
		if err := raw.PutTimer(ctx, key, time.Now().UTC().Add(-time.Minute), []byte("timer")); err != nil {
			t.Fatalf("PutTimer: %v", err)
		}
		claimed, err := raw.ClaimTimer(ctx, key, "owner_1", time.Hour)
		if err != nil || !claimed {
			t.Fatalf("ClaimTimer = %v, %v", claimed, err)
		}

		_, err = store.SaveWaitTransition(ctx, WaitTransitionRequest{
			Execution: exec,
			Effects: WaitEffects{DeleteTimers: []WaitTimerDelete{{
				Key: key, Owner: "owner_2",
			}}},
		})
		if !errors.Is(err, ErrWaitTimerLeaseLost) {
			t.Fatalf("error = %v, want ErrWaitTimerLeaseLost", err)
		}
		if exec.Revision() != 1 {
			t.Fatalf("lease-lost commit changed revision to %d", exec.Revision())
		}

		result, err := store.SaveWaitTransition(ctx, WaitTransitionRequest{
			Execution: exec,
			Effects: WaitEffects{DeleteTimers: []WaitTimerDelete{{
				Key: key, Owner: "owner_1",
			}}},
		})
		if err != nil || result.Revision != 2 {
			t.Fatalf("owner commit = %+v, %v; want revision 2", result, err)
		}
		if _, err := raw.GetTimer(ctx, key); !errors.Is(err, storage.ErrTimerNotFound) {
			t.Fatalf("owned timer still present: %v", err)
		}
	})
}

func TestWaitTimerFencingOperations(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	key := "timers/fencing/cap/attempt"
	if err := raw.PutTimer(ctx, key, time.Now().UTC().Add(-time.Minute), []byte("timer")); err != nil {
		t.Fatalf("PutTimer: %v", err)
	}

	claimed, err := store.ClaimWaitTimer(ctx, key, "owner_1", time.Hour)
	if err != nil || !claimed {
		t.Fatalf("ClaimWaitTimer = %v, %v", claimed, err)
	}
	if err := store.RenewWaitTimer(ctx, key, "owner_1", time.Hour); err != nil {
		t.Fatalf("RenewWaitTimer owner: %v", err)
	}
	if err := store.RenewWaitTimer(ctx, key, "owner_2", time.Hour); !errors.Is(err, ErrWaitTimerLeaseLost) {
		t.Fatalf("renew by other owner = %v, want ErrWaitTimerLeaseLost", err)
	}
	if deleted, err := store.DeleteWaitTimerOwned(ctx, key, "owner_2"); err != nil || deleted {
		t.Fatalf("delete by other owner = %v, %v; want false", deleted, err)
	}
	if deleted, err := store.DeleteWaitTimerOwned(ctx, key, "owner_1"); err != nil || !deleted {
		t.Fatalf("delete by owner = %v, %v; want true", deleted, err)
	}
	if deleted, err := store.DeleteWaitTimerOwned(ctx, key, "owner_1"); err != nil || deleted {
		t.Fatalf("second delete = %v, %v; want false", deleted, err)
	}

	if _, err := store.ClaimWaitTimer(ctx, key, "", time.Minute); !errors.Is(err, storage.ErrTimerOwnerEmpty) {
		t.Fatalf("empty claim owner = %v, want ErrTimerOwnerEmpty", err)
	}
	if _, err := store.ClaimWaitTimer(ctx, key, "owner_1", 0); err == nil {
		t.Fatal("non-positive lease was accepted")
	}
	if err := store.RenewWaitTimer(ctx, key, "", time.Minute); !errors.Is(err, storage.ErrTimerOwnerEmpty) {
		t.Fatalf("empty renew owner = %v, want ErrTimerOwnerEmpty", err)
	}
	if _, err := store.DeleteWaitTimerOwned(ctx, key, ""); !errors.Is(err, storage.ErrTimerOwnerEmpty) {
		t.Fatalf("empty delete owner = %v, want ErrTimerOwnerEmpty", err)
	}
}

func TestDueWaitTimersRejectsPayloadKeyIdentityMismatch(t *testing.T) {
	ctx := context.Background()
	for _, mismatch := range []string{"execution", "capability"} {
		t.Run(mismatch, func(t *testing.T) {
			raw := storage.NewMemoryStore()
			store := NewExecutionStore(raw)
			exec := newWaitExecution(t, shared.ID("cap_a"))
			if err := store.Add(ctx, exec); err != nil {
				t.Fatalf("Add: %v", err)
			}
			attempt := shared.ID("attempt_a")
			payload := WaitTimerPayload{
				ExecutionID: exec.ID, CapabilityID: shared.ID("cap_a"), AttemptID: attempt,
			}
			switch mismatch {
			case "execution":
				payload.ExecutionID = "exec_other"
			case "capability":
				payload.CapabilityID = "cap_other"
			case "attempt":
				payload.AttemptID = "attempt_other"
			}
			dueAt := time.Now().UTC().Add(-time.Minute)
			encoded, err := EncodeWaitTimer(payload)
			if err != nil {
				t.Fatalf("EncodeWaitTimer: %v", err)
			}
			key, err := WaitTimerKey(exec.ID, shared.ID("cap_a"), attempt)
			if err != nil {
				t.Fatalf("WaitTimerKey: %v", err)
			}
			if err := raw.PutTimer(ctx, key, dueAt, encoded); err != nil {
				t.Fatalf("PutTimer: %v", err)
			}
			if err := raw.WithTx(ctx, func(tx storage.Tx) error {
				return putWaitDueIndexInTx(ctx, tx, exec.InstanceID, key, dueAt)
			}); err != nil {
				t.Fatalf("put due index: %v", err)
			}
			if _, err := store.DueWaitTimersForInstance(ctx, exec.InstanceID, time.Now().UTC(), 10); err == nil {
				t.Fatal("due timer with mismatched key/payload identity was accepted")
			}
		})
	}
}

func TestDueWaitTimersAcceptsStaleAttemptIdentityForRetirement(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	exec := newWaitExecution(t, shared.ID("cap_a"))
	if err := store.Add(ctx, exec); err != nil {
		t.Fatalf("Add: %v", err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	key, err := WaitTimerKey(exec.ID, shared.ID("cap_a"), shared.ID("attempt_old"))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: exec.ID, CapabilityID: shared.ID("cap_a"), AttemptID: shared.ID("attempt_new"),
		InstanceID: exec.InstanceID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.PutTimer(ctx, key, dueAt, payload); err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTimer(ctx, func(tx storage.TimerTx) error {
		return putWaitDueIndexInTx(ctx, tx, exec.InstanceID, key, dueAt)
	}); err != nil {
		t.Fatalf("put due index: %v", err)
	}
	got, err := store.DueWaitTimersForInstance(ctx, exec.InstanceID, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(got) != 1 || got[0].Key != key {
		t.Fatalf("stale-attempt timer discovery = %+v, want timer %s eligible for state-based retirement", got, key)
	}
}

func TestDueWaitTimersReturnsEarliestBoundedPage(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	exec := newWaitExecution(t, shared.ID("cap_ordered"))
	if err := store.Add(ctx, exec); err != nil {
		t.Fatalf("Add: %v", err)
	}
	base := time.Now().UTC().Add(-time.Hour)
	var expected []string
	if err := raw.WithTimer(ctx, func(tx storage.TimerTx) error {
		for i := 0; i < 5; i++ {
			attempt := shared.ID(fmt.Sprintf("attempt_%02d", i))
			timerKey, err := WaitTimerKey(exec.ID, shared.ID("cap_ordered"), attempt)
			if err != nil {
				return err
			}
			dueAt := base.Add(time.Duration(i) * time.Minute)
			payload, err := EncodeWaitTimer(WaitTimerPayload{
				ExecutionID: exec.ID, CapabilityID: "cap_ordered", AttemptID: attempt, InstanceID: exec.InstanceID,
			})
			if err != nil {
				return err
			}
			if err := tx.PutTimer(ctx, timerKey, dueAt, payload); err != nil {
				return err
			}
			if err := putWaitDueIndexInTx(ctx, tx, exec.InstanceID, timerKey, dueAt); err != nil {
				return err
			}
			if i < 2 {
				expected = append(expected, timerKey)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed ordered indexes: %v", err)
	}
	got, err := store.DueWaitTimersForInstance(ctx, exec.InstanceID, time.Now().UTC(), 2)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("returned %d timers, want 2", len(got))
	}
	for i := range expected {
		if got[i].Key != expected[i] {
			t.Fatalf("timer[%d] = %q, want earliest %q", i, got[i].Key, expected[i])
		}
	}
}

func TestDueWaitTimersMigratesLegacyIndexToOrderedIndex(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_legacy_migration")
	timerKey, err := storage.TimerKey("exec_legacy", "cap_a", "attempt_a")
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: "exec_legacy", CapabilityID: "cap_a", AttemptID: "attempt_a", InstanceID: instanceID,
	})
	if err != nil {
		t.Fatal(err)
	}
	legacyIndex, err := storage.WaitDueKey(string(instanceID), timerKey)
	if err != nil {
		t.Fatal(err)
	}
	orderedIndex, err := storage.WaitDueTimeKey(string(instanceID), dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	lookupKey, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTimer(ctx, func(tx storage.TimerTx) error {
		if err := tx.PutTimer(ctx, timerKey, dueAt, payload); err != nil {
			return err
		}
		if err := tx.Put(ctx, legacyIndex, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
			return err
		}
		return tx.Put(ctx, lookupKey, []byte(legacyIndex))
	}); err != nil {
		t.Fatalf("seed legacy timer: %v", err)
	}
	got, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(got) != 1 || got[0].Key != timerKey {
		t.Fatalf("discovered timers = %+v, want %s", got, timerKey)
	}
	if _, err := raw.Get(ctx, legacyIndex); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("legacy index remains after migration: %v", err)
	}
	if value, err := raw.Get(ctx, orderedIndex); err != nil || string(value) != dueAt.Format(time.RFC3339Nano) {
		t.Fatalf("ordered index = %q, %v; want due timestamp", value, err)
	}
	if value, err := raw.Get(ctx, lookupKey); err != nil || string(value) != orderedIndex {
		t.Fatalf("reverse lookup = %q, %v; want %q", value, err, orderedIndex)
	}
}

func TestDueWaitTimersMigratesLegacyIndexesAcrossPages(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_legacy_pages")
	dueAt := time.Now().UTC().Add(-time.Minute)
	const count = 260
	legacyKeys := make([]string, 0, count)
	if err := raw.WithTimer(ctx, func(tx storage.TimerTx) error {
		for i := 0; i < count; i++ {
			capabilityID := shared.ID(fmt.Sprintf("cap_%03d", i))
			attemptID := shared.ID(fmt.Sprintf("attempt_%03d", i))
			timerKey, err := storage.TimerKey("exec_legacy_pages", string(capabilityID), string(attemptID))
			if err != nil {
				return err
			}
			payload, err := EncodeWaitTimer(WaitTimerPayload{
				ExecutionID: "exec_legacy_pages", CapabilityID: capabilityID, AttemptID: attemptID, InstanceID: instanceID,
			})
			if err != nil {
				return err
			}
			legacyIndex, err := storage.WaitDueKey(string(instanceID), timerKey)
			if err != nil {
				return err
			}
			lookupKey, err := storage.WaitDueLookupKey(timerKey)
			if err != nil {
				return err
			}
			if err := tx.PutTimer(ctx, timerKey, dueAt, payload); err != nil {
				return err
			}
			if err := tx.Put(ctx, legacyIndex, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
				return err
			}
			if err := tx.Put(ctx, lookupKey, []byte(legacyIndex)); err != nil {
				return err
			}
			legacyKeys = append(legacyKeys, legacyIndex)
		}
		return nil
	}); err != nil {
		t.Fatalf("seed legacy timer pages: %v", err)
	}
	got, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), count)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(got) != count {
		t.Fatalf("migrated due timers = %d, want %d", len(got), count)
	}
	for _, key := range legacyKeys {
		if _, err := raw.Get(ctx, key); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("legacy index %s remains after paged migration: %v", key, err)
		}
	}
}

func TestDueWaitTimersMigrationPreservesNewerOrderedPointer(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_legacy_pointer")
	timerKey, err := storage.TimerKey("exec_legacy_pointer", "cap_a", "attempt_a")
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	legacyDue := dueAt.Add(-time.Hour)
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: "exec_legacy_pointer", CapabilityID: "cap_a", AttemptID: "attempt_a", InstanceID: instanceID,
	})
	if err != nil {
		t.Fatal(err)
	}
	legacyIndex, err := storage.WaitDueKey(string(instanceID), timerKey)
	if err != nil {
		t.Fatal(err)
	}
	orderedIndex, err := storage.WaitDueTimeKey(string(instanceID), dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	lookupKey, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTimer(ctx, func(tx storage.TimerTx) error {
		if err := tx.PutTimer(ctx, timerKey, dueAt, payload); err != nil {
			return err
		}
		if err := tx.Put(ctx, legacyIndex, []byte(legacyDue.Format(time.RFC3339Nano))); err != nil {
			return err
		}
		if err := tx.Put(ctx, orderedIndex, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
			return err
		}
		return tx.Put(ctx, lookupKey, []byte(orderedIndex))
	}); err != nil {
		t.Fatalf("seed legacy and ordered indexes: %v", err)
	}
	got, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(got) != 1 || got[0].Key != timerKey || !got[0].DueAt.Equal(dueAt) {
		t.Fatalf("discovered timers = %+v, want current ordered timer at %s", got, dueAt)
	}
	if _, err := raw.Get(ctx, legacyIndex); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("stale legacy index remains: %v", err)
	}
	if value, err := raw.Get(ctx, lookupKey); err != nil || string(value) != orderedIndex {
		t.Fatalf("newer reverse pointer = %q, %v; want %q", value, err, orderedIndex)
	}
}

func TestDueWaitTimersRepairsForeignInstanceIndex(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_local")
	foreignInstance := shared.ID("inst_foreign")
	exec := newWaitExecution(t, shared.ID("cap_a"))
	if err := store.Add(ctx, exec); err != nil {
		t.Fatalf("Add: %v", err)
	}
	attempt := shared.NewID("attempt_")
	timerKey, err := WaitTimerKey(exec.ID, shared.ID("cap_a"), attempt)
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: exec.ID, CapabilityID: shared.ID("cap_a"), AttemptID: attempt, InstanceID: foreignInstance,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.PutTimer(ctx, timerKey, dueAt, payload); err != nil {
		t.Fatal(err)
	}
	indexKey, _ := storage.WaitDueKey(string(instanceID), timerKey)
	lookupKey, _ := storage.WaitDueLookupKey(timerKey)
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.Put(ctx, indexKey, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
			return err
		}
		return tx.Put(ctx, lookupKey, []byte(indexKey))
	}); err != nil {
		t.Fatal(err)
	}
	got, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("foreign timer returned: %+v", got)
	}
	if _, err := raw.Get(ctx, indexKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("foreign instance index remains: %v", err)
	}
	if _, err := raw.Get(ctx, lookupKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("foreign instance lookup remains: %v", err)
	}
	if _, err := raw.GetTimer(ctx, timerKey); err != nil {
		t.Fatalf("foreign timer itself was deleted: %v", err)
	}
}

func TestDueWaitTimersForeignIndexCleanupPreservesReassignedLookup(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_local")
	timerKey, _ := storage.TimerKey("exec_foreign", "cap_a", "attempt_a")
	dueAt := time.Now().UTC().Add(-time.Minute)
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: "exec_foreign", CapabilityID: "cap_a", AttemptID: "attempt_a", InstanceID: "inst_foreign",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.PutTimer(ctx, timerKey, dueAt, payload); err != nil {
		t.Fatal(err)
	}
	staleIndex, _ := storage.WaitDueKey(string(instanceID), timerKey)
	reassignedIndex, _ := storage.WaitDueKey("inst_reassigned", timerKey)
	lookupKey, _ := storage.WaitDueLookupKey(timerKey)
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.Put(ctx, staleIndex, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
			return err
		}
		return tx.Put(ctx, lookupKey, []byte(reassignedIndex))
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10); err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if _, err := raw.Get(ctx, staleIndex); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("stale foreign index remains: %v", err)
	}
	if got, err := raw.Get(ctx, lookupKey); err != nil || string(got) != reassignedIndex {
		t.Fatalf("reassigned lookup = %q, %v; want %q", got, err, reassignedIndex)
	}
	if _, err := raw.GetTimer(ctx, timerKey); err != nil {
		t.Fatalf("foreign timer was deleted: %v", err)
	}
}

func TestDueWaitTimersIgnoreForeignInstancePayload(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	exec := newWaitExecution(t, shared.ID("cap_a"))
	if err := store.Add(ctx, exec); err != nil {
		t.Fatalf("Add: %v", err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	attempt := shared.NewID("attempt_")
	key, err := WaitTimerKey(exec.ID, shared.ID("cap_a"), attempt)
	if err != nil {
		t.Fatalf("WaitTimerKey: %v", err)
	}
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: exec.ID, CapabilityID: shared.ID("cap_a"), AttemptID: attempt, InstanceID: "inst_foreign",
	})
	if err != nil {
		t.Fatalf("EncodeWaitTimer: %v", err)
	}
	if err := raw.PutTimer(ctx, key, dueAt, payload); err != nil {
		t.Fatalf("PutTimer: %v", err)
	}
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		return putWaitDueIndexInTx(ctx, tx, exec.InstanceID, key, dueAt)
	}); err != nil {
		t.Fatalf("put due index: %v", err)
	}
	got, err := store.DueWaitTimersForInstance(ctx, exec.InstanceID, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("foreign-instance timer returned: %+v", got)
	}
}

func TestDueWaitTimersRepairsDanglingIndexAndLookup(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_1")
	timerKey, err := storage.TimerKey("exec_missing", "cap_a", "attempt_a")
	if err != nil {
		t.Fatal(err)
	}
	indexKey, err := storage.WaitDueKey(string(instanceID), timerKey)
	if err != nil {
		t.Fatal(err)
	}
	lookupKey, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.Put(ctx, indexKey, []byte(time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano))); err != nil {
			return err
		}
		return tx.Put(ctx, lookupKey, []byte(indexKey))
	}); err != nil {
		t.Fatalf("seed dangling due index: %v", err)
	}
	got, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("returned timers = %+v, want none", got)
	}
	if _, err := raw.Get(ctx, indexKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("dangling due index remains: %v", err)
	}
	if _, err := raw.Get(ctx, lookupKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("dangling reverse lookup remains: %v", err)
	}
}

func TestDueWaitTimersDanglingCleanupPreservesReassignedLookup(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_1")
	timerKey, err := storage.TimerKey("exec_missing", "cap_a", "attempt_a")
	if err != nil {
		t.Fatal(err)
	}
	staleIndex, err := storage.WaitDueKey(string(instanceID), timerKey)
	if err != nil {
		t.Fatal(err)
	}
	currentIndex, err := storage.WaitDueKey("inst_other", timerKey)
	if err != nil {
		t.Fatal(err)
	}
	lookupKey, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.Put(ctx, staleIndex, []byte(time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano))); err != nil {
			return err
		}
		return tx.Put(ctx, lookupKey, []byte(currentIndex))
	}); err != nil {
		t.Fatalf("seed reassigned lookup: %v", err)
	}
	if _, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10); err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if _, err := raw.Get(ctx, staleIndex); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("stale index remains: %v", err)
	}
	if got, err := raw.Get(ctx, lookupKey); err != nil || string(got) != currentIndex {
		t.Fatalf("reassigned lookup = %q, %v; want %q", got, err, currentIndex)
	}
}

func TestWaitDueIndexHelpersRejectCrossTimerLookup(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	timerA, _ := storage.TimerKey("exec_a", "cap_a", "attempt_a")
	timerB, _ := storage.TimerKey("exec_b", "cap_b", "attempt_b")
	indexB, _ := storage.WaitDueKey("inst_a", timerB)
	lookupA, _ := storage.WaitDueLookupKey(timerA)
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.Put(ctx, indexB, []byte(time.Now().UTC().Format(time.RFC3339Nano))); err != nil {
			return err
		}
		return tx.Put(ctx, lookupA, []byte(indexB))
	}); err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		return deleteWaitDueIndexInTx(ctx, tx, timerA)
	}); err == nil {
		t.Fatal("delete accepted a reverse lookup to another timer")
	}
	if _, err := raw.Get(ctx, indexB); err != nil {
		t.Fatalf("cross-owned index was deleted: %v", err)
	}
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		return putWaitDueIndexInTx(ctx, tx, "inst_new", timerA, time.Now().UTC())
	}); err == nil {
		t.Fatal("replacement accepted a reverse lookup to another timer")
	}
	if _, err := raw.Get(ctx, indexB); err != nil {
		t.Fatalf("replacement deleted cross-owned index: %v", err)
	}
	if got, err := raw.Get(ctx, lookupA); err != nil || string(got) != indexB {
		t.Fatalf("corrupt lookup changed: %q, %v", got, err)
	}
}

func TestWaitDueIndexDeleteRejectsMalformedReverseLookup(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	timerKey, _ := storage.TimerKey("exec_a", "cap_a", "attempt_a")
	lookupKey, _ := storage.WaitDueLookupKey(timerKey)
	if err := raw.Put(ctx, lookupKey, []byte("not/a/wait_due_key")); err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		return deleteWaitDueIndexInTx(ctx, tx, timerKey)
	}); err == nil {
		t.Fatal("delete accepted malformed reverse lookup")
	}
	if got, err := raw.Get(ctx, lookupKey); err != nil || string(got) != "not/a/wait_due_key" {
		t.Fatalf("malformed lookup was changed: %q, %v", got, err)
	}
}

func TestWaitKeysAndPayloadEncodeDecode(t *testing.T) {
	key, err := WaitTimerKey("exec_1", "cap_1", "attempt_1")
	if err != nil || key != "timers/exec_1/cap_1/attempt_1" {
		t.Fatalf("WaitTimerKey = %q, %v", key, err)
	}
	if _, err := WaitTimerKey("exec_1", "cap_1", ""); err == nil {
		t.Fatal("wait timer key accepted an empty attempt ID")
	}
	if _, err := SignalDeliveryKey("exec_1", ""); err == nil {
		t.Fatal("delivery key accepted an empty ID")
	}
	if _, err := SignalDeliveryKey("exec_1", "../escape"); !errors.Is(err, storage.ErrInvalidKey) {
		t.Fatalf("traversal delivery key error = %v, want ErrInvalidKey", err)
	}

	encoded, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: "exec_1", CapabilityID: "cap_1", WaitType: WaitTypeTimer, AttemptID: "attempt_1",
	})
	if err != nil {
		t.Fatalf("EncodeWaitTimer: %v", err)
	}
	decoded, err := DecodeWaitTimer(encoded)
	if err != nil {
		t.Fatalf("DecodeWaitTimer: %v", err)
	}
	if decoded.ExecutionID != "exec_1" || decoded.CapabilityID != "cap_1" || decoded.WaitType != WaitTypeTimer || decoded.AttemptID != "attempt_1" {
		t.Fatalf("decoded payload = %+v", decoded)
	}
	if _, err := DecodeWaitTimer([]byte("{not json")); err == nil {
		t.Fatal("malformed timer payload was accepted")
	}
	if _, err := DecodeWaitTimer([]byte(`{"wait_type":"timer"}`)); err == nil {
		t.Fatal("timer payload without IDs was accepted")
	}
}

func TestSignalDeliveryPayloadHashIsCanonical(t *testing.T) {
	first, err := NewSignalDelivery("exec_1", "cap_1", "del_1", "approval", "", map[string]any{"a": 1, "b": 2})
	if err != nil {
		t.Fatalf("NewSignalDelivery: %v", err)
	}
	second, err := NewSignalDelivery("exec_1", "cap_1", "del_1", "approval", "", map[string]any{"b": 2, "a": 1})
	if err != nil {
		t.Fatalf("NewSignalDelivery: %v", err)
	}
	if first.PayloadHash != second.PayloadHash {
		t.Fatalf("payload hash depends on map order: %q vs %q", first.PayloadHash, second.PayloadHash)
	}
	changed, err := NewSignalDelivery("exec_1", "cap_1", "del_1", "approval", "", map[string]any{"a": 2, "b": 2})
	if err != nil {
		t.Fatalf("NewSignalDelivery: %v", err)
	}
	if changed.PayloadHash == first.PayloadHash {
		t.Fatal("different payloads produced the same hash")
	}
	if _, err := NewSignalDelivery("exec_1", "cap_1", "", "approval", "", nil); err == nil {
		t.Fatal("delivery without an ID was accepted")
	}
}

func TestSaveTerminalTransitionClearsWaitTimersAndDueIndexes(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	lease, err := raw.AcquireOwnerLease(ctx, "owner-terminal", storage.OwnerRoleProject)
	if err != nil {
		t.Fatalf("AcquireOwnerLease: %v", err)
	}
	store := NewExecutionStore(raw)
	execution := newWaitExecution(t, shared.ID("cap_a"))
	if err := store.Add(ctx, execution); err != nil {
		t.Fatalf("Add: %v", err)
	}
	makeRunning(t, execution, shared.ID("cap_a"))
	dueAt := time.Now().UTC().Add(time.Hour)
	attempt := shared.NewID("attempt_")
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: execution.ID, CapabilityID: shared.ID("cap_a"), AttemptID: attempt,
	})
	if err != nil {
		t.Fatalf("EncodeWaitTimer: %v", err)
	}
	timerKey, timerWrite := waitTimerFixture(t, execution, shared.ID("cap_a"), attempt, dueAt, payload)
	if _, err := store.SaveWaitTransition(ctx, WaitTransitionRequest{
		Execution: execution, Effects: WaitEffects{PutTimers: []WaitTimerWrite{timerWrite}},
	}); err != nil {
		t.Fatalf("persist timer: %v", err)
	}
	if !execution.MarkCompleted() {
		t.Fatal("MarkCompleted returned false")
	}
	if err := store.SaveTransition(ctx, execution, nil, "owner-terminal", lease.Revision); err != nil {
		t.Fatalf("SaveTransition: %v", err)
	}
	if keys, err := raw.ListTimers(ctx, "timers/"+string(execution.ID)+"/"); err != nil || len(keys) != 0 {
		t.Fatalf("terminal transition retained timers %v, err=%v", keys, err)
	}
	lookup, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Get(ctx, lookup); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("terminal transition retained due lookup %s: %v", lookup, err)
	}
}

func TestSaveTransitionRejectsExpiredOwnerInsideCommitTransaction(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	lease, err := raw.AcquireOwnerLease(ctx, "owner-a", storage.OwnerRoleProject)
	if err != nil {
		t.Fatal(err)
	}
	store := NewExecutionStore(raw)
	exec := newWaitExecution(t, shared.ID("cap_fenced"))
	if err := store.Add(ctx, exec); err != nil {
		t.Fatal(err)
	}

	lease.LeaseExpiresAt = time.Now().UTC().Add(-time.Second)
	encoded, err := json.Marshal(lease)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Put(ctx, storage.OwnerLeaseKey, encoded); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveTransition(ctx, exec, nil, "owner-a", lease.Revision); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("SaveTransition error = %v, want owner conflict", err)
	}
	if got := durableRevision(t, store, exec.ID); got != 1 {
		t.Fatalf("durable revision after stale owner transition = %d, want 1", got)
	}
}

func TestSaveWaitTransitionRejectsExpiredTimerLeaseAtomically(t *testing.T) {
	ctx := context.Background()
	store, exec, raw := newStoredWaitExecution(t, shared.ID("cap_expired_timer"))
	key, err := WaitTimerKey(exec.ID, shared.ID("cap_expired_timer"), shared.ID("attempt_expired"))
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: exec.ID, CapabilityID: shared.ID("cap_expired_timer"), AttemptID: shared.ID("attempt_expired"),
		InstanceID: exec.InstanceID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.PutTimer(ctx, key, dueAt, payload); err != nil {
		t.Fatal(err)
	}
	indexKey, err := storage.WaitDueTimeKey(string(exec.InstanceID), dueAt, key)
	if err != nil {
		t.Fatal(err)
	}
	lookupKey, err := storage.WaitDueLookupKey(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.Put(ctx, indexKey, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
			return err
		}
		return tx.Put(ctx, lookupKey, []byte(indexKey))
	}); err != nil {
		t.Fatal(err)
	}
	claimed, err := store.ClaimWaitTimer(ctx, key, "timer-worker", time.Nanosecond)
	if err != nil || !claimed {
		t.Fatalf("ClaimWaitTimer = %v, %v; want true, nil", claimed, err)
	}
	time.Sleep(2 * time.Millisecond)

	if !exec.MarkCompleted() {
		t.Fatal("MarkCompleted returned false")
	}
	_, err = store.SaveWaitTransition(ctx, WaitTransitionRequest{
		Execution: exec,
		Effects:   WaitEffects{DeleteTimers: []WaitTimerDelete{{Key: key, Owner: "timer-worker", RequireExisting: true}}},
	})
	if !errors.Is(err, ErrWaitTimerLeaseLost) {
		t.Fatalf("SaveWaitTransition error = %v, want ErrWaitTimerLeaseLost", err)
	}
	if got := durableRevision(t, store, exec.ID); got != 1 {
		t.Fatalf("durable revision after expired timer commit = %d, want 1", got)
	}
	if got := exec.Revision(); got != 1 {
		t.Fatalf("in-memory revision after expired timer commit = %d, want 1", got)
	}
	if _, err := raw.GetTimer(ctx, key); err != nil {
		t.Fatalf("expired timer was deleted despite rejected transition: %v", err)
	}
	if _, err := raw.Get(ctx, indexKey); err != nil {
		t.Fatalf("wait due index was deleted despite rejected transition: %v", err)
	}
	if reverse, err := raw.Get(ctx, lookupKey); err != nil || string(reverse) != indexKey {
		t.Fatalf("wait due reverse lookup = %q, %v; want %q", reverse, err, indexKey)
	}
}

func TestSaveWaitTransitionRejectsExpiredOwnerInsideCommitTransaction(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	lease, err := raw.AcquireOwnerLease(ctx, "owner-a", storage.OwnerRoleProject)
	if err != nil {
		t.Fatal(err)
	}
	store := NewExecutionStore(raw)
	exec := newWaitExecution(t, shared.ID("cap_wait_fenced"))
	if err := store.Add(ctx, exec); err != nil {
		t.Fatal(err)
	}

	lease.LeaseExpiresAt = time.Now().UTC().Add(-time.Second)
	encoded, err := json.Marshal(lease)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Put(ctx, storage.OwnerLeaseKey, encoded); err != nil {
		t.Fatal(err)
	}
	_, err = store.SaveWaitTransition(ctx, WaitTransitionRequest{
		Execution:     exec,
		OwnerID:       "owner-a",
		OwnerRevision: lease.Revision,
	})
	if !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("SaveWaitTransition error = %v, want owner conflict", err)
	}
	if got := durableRevision(t, store, exec.ID); got != 1 {
		t.Fatalf("durable revision after stale wait transition = %d, want 1", got)
	}
}

func TestFencedDispatchClaimRejectsExpiredRuntimeOwner(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	lease, err := raw.AcquireOwnerLease(ctx, "runtime-owner", storage.OwnerRoleProject)
	if err != nil {
		t.Fatal(err)
	}
	store := NewExecutionStore(raw)
	intent := NewDispatchIntent("exec_fenced", "cap_fenced", "attempt_fenced")
	if err := store.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatal(err)
	}
	lease.LeaseExpiresAt = time.Now().UTC().Add(-time.Second)
	encoded, err := json.Marshal(lease)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Put(ctx, storage.OwnerLeaseKey, encoded); err != nil {
		t.Fatal(err)
	}
	_, won, err := store.ClaimDispatchIntentFenced(ctx, intent, "dispatch-owner", time.Minute, "runtime-owner", lease.Revision)
	if !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("fenced claim error = %v, want owner conflict", err)
	}
	if won {
		t.Fatal("expired runtime owner claimed dispatch intent")
	}
	key, err := dispatchIntentKey(intent.ExecutionID, intent.CapabilityID, intent.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	data, err := raw.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	var stored DispatchIntent
	if err := json.Unmarshal(data, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Owner != "" {
		t.Fatalf("failed claim mutated intent owner to %q", stored.Owner)
	}
}

func TestFencedDispatchCompletionRejectsExpiredRuntimeOwner(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	lease, err := raw.AcquireOwnerLease(ctx, "runtime-owner", storage.OwnerRoleProject)
	if err != nil {
		t.Fatal(err)
	}
	store := NewExecutionStore(raw)
	intent := NewDispatchIntent("exec_complete_fenced", "cap_fenced", "attempt_fenced")
	if err := store.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatal(err)
	}
	if _, won, err := store.ClaimDispatchIntent(ctx, intent, "dispatch-owner", time.Minute); err != nil || !won {
		t.Fatalf("initial dispatch claim won=%v err=%v", won, err)
	}
	lease.LeaseExpiresAt = time.Now().UTC().Add(-time.Second)
	encoded, err := json.Marshal(lease)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Put(ctx, storage.OwnerLeaseKey, encoded); err != nil {
		t.Fatal(err)
	}
	if err := store.CompleteDispatchIntentFenced(ctx, intent.ExecutionID, intent.CapabilityID, intent.AttemptID, "dispatch-owner", "runtime-owner", lease.Revision); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("fenced completion error = %v, want owner conflict", err)
	}
	key, err := dispatchIntentKey(intent.ExecutionID, intent.CapabilityID, intent.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Get(ctx, key); err != nil {
		t.Fatalf("stale owner deleted dispatch intent: %v", err)
	}
}

func TestWaitTimerOperationsRejectPreemptedRuntimeOwner(t *testing.T) {
	ctx := context.Background()
	raw := openTestStore(t)
	store := NewExecutionStore(raw)
	daemon, err := raw.AcquireOwnerLease(ctx, "daemon-timer-owner", storage.OwnerRoleDaemon)
	if err != nil {
		t.Fatalf("acquire daemon lease: %v", err)
	}
	key, err := WaitTimerKey("exec_timer", "cap_timer", "attempt_timer")
	if err != nil {
		t.Fatalf("build wait timer key: %v", err)
	}
	if err := raw.PutTimer(ctx, key, time.Now().UTC().Add(-time.Second), []byte("{}")); err != nil {
		t.Fatalf("put wait timer: %v", err)
	}
	claimed, err := store.ClaimWaitTimerFenced(ctx, key, "daemon-timer-claim", time.Minute, daemon.OwnerID, daemon.Revision)
	if err != nil || !claimed {
		t.Fatalf("daemon timer claim = %v, %v; want true, nil", claimed, err)
	}

	project, err := raw.AcquireOwnerLease(ctx, "project-timer-owner", storage.OwnerRoleProject)
	if err != nil {
		t.Fatalf("preempt daemon lease: %v", err)
	}
	if project.Revision <= daemon.Revision {
		t.Fatalf("project revision = %d, want greater than daemon revision %d", project.Revision, daemon.Revision)
	}

	if err := store.RenewWaitTimerFenced(ctx, key, "daemon-timer-claim", time.Minute, daemon.OwnerID, daemon.Revision); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("stale timer renewal error = %v, want owner conflict", err)
	}
	deleted, err := store.DeleteWaitTimerOwnedFenced(ctx, key, "daemon-timer-claim", daemon.OwnerID, daemon.Revision)
	if !errors.Is(err, storage.ErrOwnerConflict) || deleted {
		t.Fatalf("stale timer delete = %v, %v; want false and owner conflict", deleted, err)
	}
	if _, err := raw.GetTimer(ctx, key); err != nil {
		t.Fatalf("stale owner removed the wait timer: %v", err)
	}
	released, err := store.ReleaseWaitTimerClaimBeforeFenced(ctx, key, "daemon-timer-claim", time.Now().UTC(), daemon.OwnerID, daemon.Revision)
	if !errors.Is(err, storage.ErrOwnerConflict) || released {
		t.Fatalf("stale owner timer release = %v, %v; want false and owner conflict", released, err)
	}
	// DueTimers intentionally returns only unclaimed or expired timers, so
	// verify the live lease by proving a different claimant cannot take it.
	reclaimed, err := raw.ClaimTimer(ctx, key, "replacement-timer-claim", time.Minute)
	if err != nil {
		t.Fatalf("claim timer after stale release: %v", err)
	}
	if reclaimed {
		t.Fatal("stale owner release removed the original live timer claim")
	}
}

func TestReleaseWaitTimerClaimPreservesDueIndexesAndAllowsReclaim(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_release_claim")
	timerKey, err := WaitTimerKey("exec_release_claim", "cap_release", "attempt_release")
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID:  "exec_release_claim",
		CapabilityID: "cap_release",
		AttemptID:    "attempt_release",
		InstanceID:   instanceID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.PutTimer(ctx, timerKey, dueAt, payload); err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		return putWaitDueIndexInTx(ctx, tx, instanceID, timerKey, dueAt)
	}); err != nil {
		t.Fatal(err)
	}
	claimed, err := store.ClaimWaitTimer(ctx, timerKey, "worker-a", time.Hour)
	if err != nil || !claimed {
		t.Fatalf("initial claim = %v, %v; want true,nil", claimed, err)
	}

	released, err := store.ReleaseWaitTimerClaimBeforeFenced(ctx, timerKey, "worker-a", time.Now().UTC(), "", 0)
	if err != nil || !released {
		t.Fatalf("release live claim = %v, %v; want true,nil", released, err)
	}
	indexKey, err := storage.WaitDueTimeKey(string(instanceID), dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	lookupKey, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if value, err := raw.Get(ctx, indexKey); err != nil || string(value) != dueAt.Format(time.RFC3339Nano) {
		t.Fatalf("due index after release = %q, %v; want preserved timestamp", value, err)
	}
	if value, err := raw.Get(ctx, lookupKey); err != nil || string(value) != indexKey {
		t.Fatalf("reverse lookup after release = %q, %v; want %q", value, err, indexKey)
	}
	due, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("discover released timer: %v", err)
	}
	if len(due) != 1 || due[0].Key != timerKey || due[0].Owner != "" || !due[0].LeaseExpiresAt.IsZero() {
		t.Fatalf("discovered timer after release = %+v; want one unclaimed timer", due)
	}
	claimed, err = store.ClaimWaitTimer(ctx, timerKey, "worker-b", time.Hour)
	if err != nil || !claimed {
		t.Fatalf("replacement claim = %v, %v; want true,nil", claimed, err)
	}
}

func TestDueWaitTimersRepairsMissingReverseLookup(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_lookup_repair")
	timerKey, err := storage.TimerKey("exec_lookup_repair", "cap_a", "attempt_a")
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: "exec_lookup_repair", CapabilityID: "cap_a", AttemptID: "attempt_a", InstanceID: instanceID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.PutTimer(ctx, timerKey, dueAt, payload); err != nil {
		t.Fatal(err)
	}
	indexKey, err := storage.WaitDueTimeKey(string(instanceID), dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	lookupKey, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Put(ctx, indexKey, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
		t.Fatal(err)
	}

	got, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(got) != 1 || got[0].Key != timerKey {
		t.Fatalf("discovered timers = %+v, want timer %s", got, timerKey)
	}
	if reverse, err := raw.Get(ctx, lookupKey); err != nil || string(reverse) != indexKey {
		t.Fatalf("repaired reverse lookup = %q, %v; want %q", reverse, err, indexKey)
	}
}

func TestDueWaitTimersMissingLookupPreservesReassignedPointer(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_lookup_old")
	timerKey, err := storage.TimerKey("exec_lookup_reassigned", "cap_a", "attempt_a")
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: "exec_lookup_reassigned", CapabilityID: "cap_a", AttemptID: "attempt_a", InstanceID: "inst_lookup_new",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.PutTimer(ctx, timerKey, dueAt, payload); err != nil {
		t.Fatal(err)
	}
	staleIndex, err := storage.WaitDueTimeKey(string(instanceID), dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	currentIndex, err := storage.WaitDueTimeKey("inst_lookup_new", dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	lookupKey, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.Put(ctx, staleIndex, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
			return err
		}
		return tx.Put(ctx, lookupKey, []byte(currentIndex))
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10); err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if reverse, err := raw.Get(ctx, lookupKey); err != nil || string(reverse) != currentIndex {
		t.Fatalf("reassigned reverse lookup = %q, %v; want %q", reverse, err, currentIndex)
	}
}

func TestDueWaitTimersRemovesDuplicateIndexWhenReverseTargetExists(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_duplicate_old")
	timerKey, err := storage.TimerKey("exec_duplicate", "cap_a", "attempt_a")
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: "exec_duplicate", CapabilityID: "cap_a", AttemptID: "attempt_a",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.PutTimer(ctx, timerKey, dueAt, payload); err != nil {
		t.Fatal(err)
	}
	duplicateIndex, err := storage.WaitDueTimeKey(string(instanceID), dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	canonicalIndex, err := storage.WaitDueTimeKey("inst_duplicate_current", dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	lookupKey, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.Put(ctx, duplicateIndex, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
			return err
		}
		if err := tx.Put(ctx, canonicalIndex, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
			return err
		}
		return tx.Put(ctx, lookupKey, []byte(canonicalIndex))
	}); err != nil {
		t.Fatal(err)
	}
	got, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("duplicate timer returned from stale instance: %+v", got)
	}
	if _, err := raw.Get(ctx, duplicateIndex); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("duplicate index remains: %v", err)
	}
	if _, err := raw.Get(ctx, canonicalIndex); err != nil {
		t.Fatalf("canonical index was removed: %v", err)
	}
	if reverse, err := raw.Get(ctx, lookupKey); err != nil || string(reverse) != canonicalIndex {
		t.Fatalf("canonical lookup changed: %q, %v", reverse, err)
	}
}

func TestDueWaitTimersRepairsDanglingReverseTargetFromLiveIndex(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_dangling_target")
	timerKey, err := storage.TimerKey("exec_dangling_target", "cap_a", "attempt_a")
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: "exec_dangling_target", CapabilityID: "cap_a", AttemptID: "attempt_a", InstanceID: instanceID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.PutTimer(ctx, timerKey, dueAt, payload); err != nil {
		t.Fatal(err)
	}
	liveIndex, err := storage.WaitDueTimeKey(string(instanceID), dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	missingIndex, err := storage.WaitDueTimeKey("inst_missing_target", dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	lookupKey, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.Put(ctx, liveIndex, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
			return err
		}
		return tx.Put(ctx, lookupKey, []byte(missingIndex))
	}); err != nil {
		t.Fatal(err)
	}
	got, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(got) != 1 || got[0].Key != timerKey {
		t.Fatalf("discovered timers = %+v, want %s", got, timerKey)
	}
	if reverse, err := raw.Get(ctx, lookupKey); err != nil || string(reverse) != liveIndex {
		t.Fatalf("dangling lookup not repaired: %q, %v; want %q", reverse, err, liveIndex)
	}
}

func TestDueWaitTimersLimitReturnsEarliestTimersNotFirstKeys(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_due_order")
	now := time.Now().UTC()
	// The timer key for exec_a sorts before exec_z, but exec_z is due first.
	// A limit of one must select by due time, not by index-key order.
	lateKey, err := storage.TimerKey("exec_a", "cap_a", "attempt_a")
	if err != nil {
		t.Fatal(err)
	}
	earlyKey, err := storage.TimerKey("exec_z", "cap_a", "attempt_a")
	if err != nil {
		t.Fatal(err)
	}
	lateDue := now.Add(-time.Minute)
	earlyDue := now.Add(-time.Hour)
	for _, item := range []struct {
		key   string
		dueAt time.Time
		exec  shared.ID
	}{
		{key: lateKey, dueAt: lateDue, exec: shared.ID("exec_a")},
		{key: earlyKey, dueAt: earlyDue, exec: shared.ID("exec_z")},
	} {
		payload, err := EncodeWaitTimer(WaitTimerPayload{
			ExecutionID: item.exec, CapabilityID: "cap_a", AttemptID: "attempt_a", InstanceID: instanceID,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := raw.PutTimer(ctx, item.key, item.dueAt, payload); err != nil {
			t.Fatal(err)
		}
		indexKey, err := storage.WaitDueTimeKey(string(instanceID), item.dueAt, item.key)
		if err != nil {
			t.Fatal(err)
		}
		if err := raw.Put(ctx, indexKey, []byte(item.dueAt.Format(time.RFC3339Nano))); err != nil {
			t.Fatal(err)
		}
	}
	got, err := store.DueWaitTimersForInstance(ctx, instanceID, now, 1)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(got) != 1 || got[0].Key != earlyKey {
		t.Fatalf("limited due timers = %+v, want earliest timer %s", got, earlyKey)
	}
}

func TestDueWaitTimersPreservesDuplicateWhenReverseTargetIsMalformed(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	store := NewExecutionStore(raw)
	instanceID := shared.ID("inst_duplicate_malformed")
	timerKey, err := storage.TimerKey("exec_duplicate_malformed", "cap_a", "attempt_a")
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	payload, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: "exec_duplicate_malformed", CapabilityID: "cap_a", AttemptID: "attempt_a",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.PutTimer(ctx, timerKey, dueAt, payload); err != nil {
		t.Fatal(err)
	}
	staleIndex, err := storage.WaitDueTimeKey(string(instanceID), dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	targetIndex, err := storage.WaitDueTimeKey("inst_duplicate_target", dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	lookupKey, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.Put(ctx, staleIndex, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
			return err
		}
		if err := tx.Put(ctx, targetIndex, []byte("not-a-timestamp")); err != nil {
			return err
		}
		return tx.Put(ctx, lookupKey, []byte(targetIndex))
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10); err == nil {
		t.Fatal("malformed reverse target was treated as authoritative")
	}
	if _, err := raw.Get(ctx, staleIndex); err != nil {
		t.Fatalf("stale index was deleted despite malformed target: %v", err)
	}
	if value, err := raw.Get(ctx, lookupKey); err != nil || string(value) != targetIndex {
		t.Fatalf("malformed reverse pointer was modified: %q, %v", value, err)
	}
}

type replacingTimerReadStore struct {
	storage.Store
	once        sync.Once
	timerKey    string
	replacement []byte
	dueAt       time.Time
	replaceErr  error
}

func (s *replacingTimerReadStore) GetTimer(ctx context.Context, key string) ([]byte, error) {
	data, err := s.Store.GetTimer(ctx, key)
	if err != nil || key != s.timerKey {
		return data, err
	}
	s.once.Do(func() {
		s.replaceErr = s.Store.PutTimer(ctx, key, s.dueAt, s.replacement)
	})
	if s.replaceErr != nil {
		return nil, s.replaceErr
	}
	return data, nil
}

func TestDueWaitTimersReturnsPayloadRevalidatedInsideTransaction(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	instanceID := shared.ID("inst_atomic_discovery")
	timerKey, err := storage.TimerKey("exec_atomic_discovery", "cap_a", "attempt_a")
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().UTC().Add(-time.Minute)
	oldData, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: "exec_atomic_discovery", CapabilityID: "cap_a", AttemptID: "attempt_a", WaitType: WaitType("old"),
	})
	if err != nil {
		t.Fatal(err)
	}
	newData, err := EncodeWaitTimer(WaitTimerPayload{
		ExecutionID: "exec_atomic_discovery", CapabilityID: "cap_a", AttemptID: "attempt_a", WaitType: WaitType("new"),
	})
	if err != nil {
		t.Fatal(err)
	}
	indexKey, err := storage.WaitDueTimeKey(string(instanceID), dueAt, timerKey)
	if err != nil {
		t.Fatal(err)
	}
	lookupKey, err := storage.WaitDueLookupKey(timerKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.WithTimer(ctx, func(tx storage.TimerTx) error {
		if err := tx.PutTimer(ctx, timerKey, dueAt, oldData); err != nil {
			return err
		}
		if err := tx.Put(ctx, indexKey, []byte(dueAt.Format(time.RFC3339Nano))); err != nil {
			return err
		}
		return tx.Put(ctx, lookupKey, []byte(indexKey))
	}); err != nil {
		t.Fatal(err)
	}
	wrapped := &replacingTimerReadStore{Store: raw, timerKey: timerKey, replacement: newData, dueAt: dueAt}
	store := NewExecutionStore(wrapped)
	due, err := store.DueWaitTimersForInstance(ctx, instanceID, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("DueWaitTimersForInstance: %v", err)
	}
	if len(due) != 1 {
		t.Fatalf("discovered %d timers, want 1", len(due))
	}
	payload, err := DecodeWaitTimer(due[0].Data)
	if err != nil {
		t.Fatal(err)
	}
	if payload.WaitType != WaitType("new") {
		t.Fatalf("returned stale timer payload wait type %q, want %q", payload.WaitType, "new")
	}
}
