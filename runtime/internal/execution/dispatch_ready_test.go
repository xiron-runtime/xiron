package execution

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	shared "github.com/xiron-runtime/xiron/shared/types/core"
)

// listRecordingStore records every List prefix while delegating to a real
// backend. It proves which namespaces discovery touches without faking storage
// semantics.
type listRecordingStore struct {
	storage.Store
	mu       sync.Mutex
	prefixes []string
	pages    []int
}

func (s *listRecordingStore) List(ctx context.Context, prefix string) ([]string, error) {
	s.mu.Lock()
	s.prefixes = append(s.prefixes, prefix)
	s.mu.Unlock()
	return s.Store.List(ctx, prefix)
}

func (s *listRecordingStore) ListAfter(ctx context.Context, prefix, after string, limit int) ([]string, error) {
	s.mu.Lock()
	s.pages = append(s.pages, limit)
	s.mu.Unlock()
	if lister, ok := s.Store.(storage.PrefixLister); ok {
		return lister.ListAfter(ctx, prefix, after, limit)
	}
	all, err := s.Store.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, limit)
	for _, key := range all {
		if key > after {
			keys = append(keys, key)
			if len(keys) == limit {
				break
			}
		}
	}
	return keys, nil
}

func (s *listRecordingStore) listedPrefixes() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.prefixes...)
}

func (s *listRecordingStore) pageLimits() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int(nil), s.pages...)
}

// executionReadCountingStore counts point reads of execution records while
// delegating to a real backend. It proves a bounded claim pass does not read
// more executions than the keys it examined.
type executionReadCountingStore struct {
	storage.Store
	prefix string
	mu     sync.Mutex
	reads  int
}

func (s *executionReadCountingStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasPrefix(key, s.prefix) {
		s.recordExecutionRead()
	}
	return s.Store.Get(ctx, key)
}

func (s *executionReadCountingStore) recordExecutionRead() {
	s.mu.Lock()
	s.reads++
	s.mu.Unlock()
}

func (s *executionReadCountingStore) WithTx(ctx context.Context, fn func(storage.Tx) error) error {
	return s.Store.WithTx(ctx, func(tx storage.Tx) error {
		return fn(&executionReadCountingTx{Tx: tx, owner: s})
	})
}

type executionReadCountingTx struct {
	storage.Tx
	owner *executionReadCountingStore
}

func (tx *executionReadCountingTx) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasPrefix(key, tx.owner.prefix) {
		tx.owner.recordExecutionRead()
	}
	return tx.Tx.Get(ctx, key)
}

func (s *executionReadCountingStore) executionReads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads
}

// dispatchIntentForInstance persists an execution with durable instance ownership
// and returns a ready intent for it. Ready-index discovery deliberately resolves
// ownership through the execution record, not through untrusted intent metadata.
func dispatchIntentForInstance(t *testing.T, store *ExecutionStore, instanceID string) *DispatchIntent {
	t.Helper()
	exec := testExecution(t)
	exec.InstanceID = shared.ID(instanceID)
	if err := store.Add(context.Background(), exec); err != nil {
		t.Fatalf("add execution for instance %s: %v", instanceID, err)
	}
	return NewDispatchIntent(exec.ID, shared.NewID("cap_"), shared.NewID("att_"))
}

// dispatchIntentForInstanceID creates a ready intent whose execution ID is
// stable, allowing tests to assert deterministic ready-index examination order.
func dispatchIntentForInstanceID(t *testing.T, store *ExecutionStore, executionID, instanceID string) *DispatchIntent {
	t.Helper()
	exec := testExecution(t)
	exec.ID = shared.ID(executionID)
	exec.InstanceID = shared.ID(instanceID)
	if err := store.Add(context.Background(), exec); err != nil {
		t.Fatalf("add execution %s for instance %s: %v", executionID, instanceID, err)
	}
	return NewDispatchIntent(exec.ID, shared.NewID("cap_"), shared.NewID("att_"))
}

func readDispatchIntent(t *testing.T, store storage.Store, intent *DispatchIntent) (*DispatchIntent, error) {
	t.Helper()
	key, err := dispatchIntentKey(intent.ExecutionID, intent.CapabilityID, intent.AttemptID)
	if err != nil {
		return nil, err
	}
	data, err := store.Get(context.Background(), key)
	if err != nil {
		return nil, err
	}
	var stored DispatchIntent
	if err := json.Unmarshal(data, &stored); err != nil {
		return nil, err
	}
	return &stored, nil
}

func readyIndexKeys(t *testing.T, store storage.Store) []string {
	t.Helper()
	prefix, err := dispatchReadyPrefix()
	if err != nil {
		t.Fatalf("ready index prefix: %v", err)
	}
	keys, err := store.List(context.Background(), prefix)
	if err != nil {
		t.Fatalf("list ready index: %v", err)
	}
	return keys
}

func TestClaimReadyDispatchIntentsUsesOnlyReadyIndex(t *testing.T) {
	base := openTestStore(t)
	recorder := &listRecordingStore{Store: base}
	s := NewExecutionStore(recorder)
	ctx := context.Background()

	intent := dispatchIntentForInstance(t, s, "inst_test")
	if err := s.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatalf("enqueue dispatch intent: %v", err)
	}

	// A historical intent record with no ready-index entry must stay invisible
	// to discovery even though it lives under the old intent prefix.
	stale := NewDispatchIntent("stale-execution", "stale-capability", "stale-attempt")
	staleKey, err := dispatchIntentKey(stale.ExecutionID, stale.CapabilityID, stale.AttemptID)
	if err != nil {
		t.Fatalf("stale intent key: %v", err)
	}
	encoded, err := json.Marshal(stale)
	if err != nil {
		t.Fatalf("marshal stale intent: %v", err)
	}
	if err := base.Put(ctx, staleKey, encoded); err != nil {
		t.Fatalf("write stale intent: %v", err)
	}

	recorder.mu.Lock()
	recorder.prefixes = nil
	recorder.mu.Unlock()
	claimed, err := s.ClaimReadyDispatchIntents(ctx, "inst_test", "reconciler", time.Minute, 10)
	if err != nil {
		t.Fatalf("claim ready dispatch intents: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed %d intents, want 1", len(claimed))
	}
	if claimed[0].ExecutionID != intent.ExecutionID || claimed[0].AttemptID != intent.AttemptID {
		t.Fatalf("claimed identity = (%s, %s), want the indexed intent", claimed[0].ExecutionID, claimed[0].AttemptID)
	}
	for _, prefix := range recorder.listedPrefixes() {
		if strings.HasPrefix(prefix, dispatchIntentNamespace) {
			t.Fatalf("discovery listed intent prefix %q; want only the ready index", prefix)
		}
	}
}

func TestClaimReadyDispatchIntentsPaginatesLargeReadyIndex(t *testing.T) {
	ctx := context.Background()
	base := storage.NewMemoryStore()
	recorder := &listRecordingStore{Store: base}
	s := NewExecutionStore(recorder)
	const total = 300
	for i := 0; i < total; i++ {
		intent := dispatchIntentForInstanceID(t, s, fmt.Sprintf("exec_page_%03d", i), "inst_page")
		if err := s.EnqueueDispatchIntent(ctx, intent); err != nil {
			t.Fatalf("enqueue intent %d: %v", i, err)
		}
	}
	claimed, err := s.ClaimReadyDispatchIntents(ctx, "inst_page", "page-worker", time.Minute, 200)
	if err != nil {
		t.Fatalf("ClaimReadyDispatchIntents: %v", err)
	}
	if len(claimed) != 200 {
		t.Fatalf("claimed %d intents, want 200", len(claimed))
	}
	pages := recorder.pageLimits()
	if len(pages) != 2 || pages[0] != 128 || pages[1] != 72 {
		t.Fatalf("ready index page limits = %v, want [128 72]", pages)
	}
	if prefixes := recorder.listedPrefixes(); len(prefixes) != 0 {
		t.Fatalf("claim used unbounded List calls: %v", prefixes)
	}
}

func TestDispatchReadyIndexLifecycleBackends(t *testing.T) {
	backends := map[string]func(*testing.T) storage.Store{
		"memory": func(t *testing.T) storage.Store { return storage.NewMemoryStore() },
		"sqlite": openTestStore,
	}
	for name, open := range backends {
		t.Run(name, func(t *testing.T) {
			store := open(t)
			ctx := context.Background()
			s := NewExecutionStore(store)
			intent := dispatchIntentForInstance(t, s, "inst_test")

			if err := s.EnqueueDispatchIntent(ctx, intent); err != nil {
				t.Fatalf("enqueue: %v", err)
			}
			if got := readyIndexKeys(t, store); len(got) != 1 {
				t.Fatalf("ready keys after enqueue = %v, want 1", got)
			}

			claimed, err := s.ClaimReadyDispatchIntents(ctx, "inst_test", "owner-a", time.Minute, 10)
			if err != nil || len(claimed) != 1 {
				t.Fatalf("batch claim = %v, %v; want 1 claim", claimed, err)
			}
			if got := readyIndexKeys(t, store); len(got) != 1 {
				t.Fatalf("ready keys after claim = %v, want 1 (expired leases must stay discoverable)", got)
			}

			if err := s.ReleaseDispatchIntent(ctx, intent.ExecutionID, intent.CapabilityID, intent.AttemptID, "owner-a"); err != nil {
				t.Fatalf("release: %v", err)
			}
			claimed, err = s.ClaimReadyDispatchIntents(ctx, "inst_test", "owner-b", time.Minute, 10)
			if err != nil || len(claimed) != 1 {
				t.Fatalf("claim after release = %v, %v; want 1 claim", claimed, err)
			}

			if err := s.CompleteDispatchIntent(ctx, intent.ExecutionID, intent.CapabilityID, intent.AttemptID, "owner-b"); err != nil {
				t.Fatalf("complete: %v", err)
			}
			if got := readyIndexKeys(t, store); len(got) != 0 {
				t.Fatalf("ready keys after complete = %v, want none", got)
			}
			if _, err := readDispatchIntent(t, store, intent); !errors.Is(err, storage.ErrNotFound) {
				t.Fatalf("intent after complete = %v, want ErrNotFound", err)
			}
		})
	}
}

func TestClaimReadyDispatchIntentsRediscoversExpiredLease(t *testing.T) {
	store := openTestStore(t)
	s := NewExecutionStore(store)
	ctx := context.Background()
	intent := dispatchIntentForInstance(t, s, "inst_test")

	if err := s.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatalf("enqueue dispatch intent: %v", err)
	}
	claimed, err := s.ClaimReadyDispatchIntents(ctx, "inst_test", "crashed", time.Millisecond, 10)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("first claim = %v, %v; want 1 claim", claimed, err)
	}
	time.Sleep(5 * time.Millisecond)

	rediscovered, err := s.ClaimReadyDispatchIntents(ctx, "inst_test", "replacement", time.Minute, 10)
	if err != nil || len(rediscovered) != 1 {
		t.Fatalf("claim after lease expiry = %v, %v; want 1 claim", rediscovered, err)
	}
	if rediscovered[0].Owner != "replacement" {
		t.Fatalf("replacement owner = %q, want replacement", rediscovered[0].Owner)
	}
}

func TestDispatchReadyIndexRemovedOnTerminalTransition(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	s := NewExecutionStore(store)
	exec := testExecution(t)
	if err := s.Add(ctx, exec); err != nil {
		t.Fatalf("add execution: %v", err)
	}
	putTestOwnerLease(t, ctx, store, "owner-1", 1)
	intent := NewDispatchIntent(exec.ID, shared.NewID("cap_"), shared.NewID("att_"))
	if err := s.SaveTransition(ctx, exec, []*DispatchIntent{intent}, "owner-1", 1); err != nil {
		t.Fatalf("save transition: %v", err)
	}
	if got := readyIndexKeys(t, store); len(got) != 1 {
		t.Fatalf("ready keys after transition = %v, want 1", got)
	}

	if !exec.MarkFailed(errors.New("terminal")) {
		t.Fatal("MarkFailed returned false")
	}
	if err := s.SaveTransition(ctx, exec, nil, "owner-1", 1); err != nil {
		t.Fatalf("save terminal transition: %v", err)
	}
	if got := readyIndexKeys(t, store); len(got) != 0 {
		t.Fatalf("ready keys after terminal transition = %v, want none", got)
	}
	claimed, err := s.ClaimReadyDispatchIntents(ctx, "inst_test", "reconciler", time.Minute, 10)
	if err != nil || len(claimed) != 0 {
		t.Fatalf("claim after terminal transition = %v, %v; want no claims", claimed, err)
	}
}

func TestDispatchReadyIndexRemovedOnCancelledWaitTransition(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	s := NewExecutionStore(store)
	exec := testExecution(t)
	if err := s.Add(ctx, exec); err != nil {
		t.Fatalf("add execution: %v", err)
	}
	putTestOwnerLease(t, ctx, store, "owner-1", 1)
	intent := NewDispatchIntent(exec.ID, shared.NewID("cap_"), shared.NewID("att_"))
	if err := s.SaveTransition(ctx, exec, []*DispatchIntent{intent}, "owner-1", 1); err != nil {
		t.Fatalf("save transition: %v", err)
	}
	if !exec.MarkCancelled(errors.New("cancelled")) {
		t.Fatal("MarkCancelled returned false")
	}
	if _, err := s.SaveWaitTransition(ctx, WaitTransitionRequest{Execution: exec}); err != nil {
		t.Fatalf("save cancelled wait transition: %v", err)
	}
	if got := readyIndexKeys(t, store); len(got) != 0 {
		t.Fatalf("ready keys after cancelled wait transition = %v, want none", got)
	}
	claimed, err := s.ClaimReadyDispatchIntents(ctx, "inst_test", "reconciler", time.Minute, 10)
	if err != nil || len(claimed) != 0 {
		t.Fatalf("claim after cancellation = %v, %v; want no claims", claimed, err)
	}
}

func TestClearDispatchIntentsRemovesReadyIndex(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	s := NewExecutionStore(store)
	intent := dispatchIntentForInstance(t, s, "inst_test")
	if err := s.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if got := readyIndexKeys(t, store); len(got) != 1 {
		t.Fatalf("ready keys after enqueue = %v, want 1", got)
	}

	if err := s.ClearDispatchIntents(ctx, intent.ExecutionID); err != nil {
		t.Fatalf("clear dispatch intents: %v", err)
	}
	if got := readyIndexKeys(t, store); len(got) != 0 {
		t.Fatalf("ready keys after clear = %v, want none", got)
	}
	claimed, err := s.ClaimReadyDispatchIntents(ctx, "inst_test", "reconciler", time.Minute, 10)
	if err != nil || len(claimed) != 0 {
		t.Fatalf("claim after clear = %v, %v; want no claims", claimed, err)
	}
}

func TestClaimReadyDispatchIntentsInstanceIsolation(t *testing.T) {
	backends := map[string]func(*testing.T) storage.Store{
		"memory": func(t *testing.T) storage.Store { return storage.NewMemoryStore() },
		"sqlite": openTestStore,
	}
	for name, open := range backends {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := open(t)
			s := NewExecutionStore(store)

			own := dispatchIntentForInstance(t, s, "inst_own")
			foreign := dispatchIntentForInstance(t, s, "inst_foreign")
			for _, intent := range []*DispatchIntent{own, foreign} {
				if err := s.EnqueueDispatchIntent(ctx, intent); err != nil {
					t.Fatalf("enqueue dispatch intent: %v", err)
				}
			}

			foreignKey, err := dispatchIntentKey(foreign.ExecutionID, foreign.CapabilityID, foreign.AttemptID)
			if err != nil {
				t.Fatalf("foreign intent key: %v", err)
			}
			foreignBefore, err := store.Get(ctx, foreignKey)
			if err != nil {
				t.Fatalf("read foreign intent before claim: %v", err)
			}

			claimed, err := s.ClaimReadyDispatchIntents(ctx, "inst_own", "reconciler", time.Minute, 10)
			if err != nil {
				t.Fatalf("claim for inst_own: %v", err)
			}
			if len(claimed) != 1 || claimed[0].ExecutionID != own.ExecutionID {
				t.Fatalf("claimed = %v, want only inst_own's intent %s", claimed, own.ExecutionID)
			}
			if claimed[0].Owner != "reconciler" {
				t.Fatalf("claimed owner = %q, want reconciler", claimed[0].Owner)
			}

			// The foreign intent must not be written at all: no owner, no lease,
			// and no other persisted field changed.
			foreignAfter, err := store.Get(ctx, foreignKey)
			if err != nil {
				t.Fatalf("read foreign intent after claim: %v", err)
			}
			if !bytes.Equal(foreignBefore, foreignAfter) {
				t.Fatalf("foreign intent changed after another instance's claim: before %s, after %s", foreignBefore, foreignAfter)
			}

			claimed, err = s.ClaimReadyDispatchIntents(ctx, "inst_foreign", "reconciler-f", time.Minute, 10)
			if err != nil {
				t.Fatalf("claim for inst_foreign: %v", err)
			}
			if len(claimed) != 1 || claimed[0].ExecutionID != foreign.ExecutionID {
				t.Fatalf("claimed = %v, want only inst_foreign's intent %s", claimed, foreign.ExecutionID)
			}
			storedForeign, err := readDispatchIntent(t, store, foreign)
			if err != nil {
				t.Fatalf("read foreign intent after its owner claimed: %v", err)
			}
			if storedForeign.Owner != "reconciler-f" {
				t.Fatalf("foreign intent owner = %q, want reconciler-f", storedForeign.Owner)
			}
			storedOwn, err := readDispatchIntent(t, store, own)
			if err != nil {
				t.Fatalf("read own intent: %v", err)
			}
			if storedOwn.Owner != "reconciler" {
				t.Fatalf("own intent owner = %q, want reconciler", storedOwn.Owner)
			}
		})
	}
}

func TestClaimReadyDispatchIntentsBoundsExamination(t *testing.T) {
	backends := map[string]func(*testing.T) storage.Store{
		"memory": func(t *testing.T) storage.Store { return storage.NewMemoryStore() },
		"sqlite": openTestStore,
	}
	for name, open := range backends {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			base := open(t)
			setup := NewExecutionStore(base)
			// The instance-scoped index contains only inst_own records. Two
			// earlier owned entries are held by live claims; the third is
			// claimable but must remain beyond this pass's examination cap.
			liveA := dispatchIntentForInstanceID(t, setup, "exec_a", "inst_own")
			liveB := dispatchIntentForInstanceID(t, setup, "exec_b", "inst_own")
			ready := dispatchIntentForInstanceID(t, setup, "exec_c", "inst_own")
			foreign := dispatchIntentForInstanceID(t, setup, "exec_z", "inst_foreign")
			for _, intent := range []*DispatchIntent{liveA, liveB, ready, foreign} {
				if err := setup.EnqueueDispatchIntent(ctx, intent); err != nil {
					t.Fatalf("enqueue dispatch intent: %v", err)
				}
			}
			for _, intent := range []*DispatchIntent{liveA, liveB} {
				if _, won, err := setup.ClaimDispatchIntent(ctx, intent, "other-owner", time.Minute); err != nil || !won {
					t.Fatalf("claim live intent %s = won %v, err %v; want success", intent.ExecutionID, won, err)
				}
			}

			executionPrefix, err := storage.Prefix("executions")
			if err != nil {
				t.Fatalf("execution prefix: %v", err)
			}
			counter := &executionReadCountingStore{Store: base, prefix: executionPrefix}
			claimStore := NewExecutionStore(counter)
			claimed, err := claimStore.ClaimReadyDispatchIntents(ctx, "inst_own", "reconciler", time.Minute, 2)
			if err != nil {
				t.Fatalf("bounded claim: %v", err)
			}
			if len(claimed) != 0 {
				t.Fatalf("claimed %d intents, want 0 under a cap of two live claims", len(claimed))
			}
			if got := counter.executionReads(); got != 2 {
				t.Fatalf("execution reads = %d, want 2", got)
			}

			for _, intent := range []*DispatchIntent{liveA, liveB} {
				stored, err := readDispatchIntent(t, base, intent)
				if err != nil {
					t.Fatalf("read live intent %s: %v", intent.ExecutionID, err)
				}
				if stored.Owner != "other-owner" {
					t.Fatalf("live-lease intent %s owner = %q, want other-owner", intent.ExecutionID, stored.Owner)
				}
			}
			storedForeign, err := readDispatchIntent(t, base, foreign)
			if err != nil {
				t.Fatalf("read foreign intent: %v", err)
			}
			if storedForeign.Owner != "" || storedForeign.LeaseExpiresAt != nil {
				t.Fatalf("foreign intent was written: owner %q, lease %v", storedForeign.Owner, storedForeign.LeaseExpiresAt)
			}

			claimed, err = claimStore.ClaimReadyDispatchIntents(ctx, "inst_own", "reconciler", time.Minute, 10)
			if err != nil {
				t.Fatalf("later claim: %v", err)
			}
			if len(claimed) != 1 || claimed[0].ExecutionID != ready.ExecutionID {
				t.Fatalf("claimed = %v, want only exec_c", claimed)
			}
			if got := counter.executionReads(); got != 5 {
				t.Fatalf("execution reads after second pass = %d, want 5", got)
			}

			claimed, err = claimStore.ClaimReadyDispatchIntents(ctx, "inst_foreign", "reconciler-f", time.Minute, 10)
			if err != nil {
				t.Fatalf("foreign claim: %v", err)
			}
			if len(claimed) != 1 || claimed[0].ExecutionID != foreign.ExecutionID {
				t.Fatalf("claimed = %v, want only %s", claimed, foreign.ExecutionID)
			}
			if got := counter.executionReads(); got != 6 {
				t.Fatalf("execution reads after third pass = %d, want 6", got)
			}
		})
	}
}

func TestClaimReadyDispatchIntentsSkipsUnattributedIntents(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	s := NewExecutionStore(store)

	orphan := NewDispatchIntent(shared.NewID("exec_"), shared.NewID("cap_"), shared.NewID("att_")) // ready intent with no execution record
	noInstance := dispatchIntentForInstanceID(t, s, "exec_no_instance", "")
	stale := NewDispatchIntent(shared.NewID("exec_"), shared.NewID("cap_"), shared.NewID("att_")) // ready key with no intent record
	for _, intent := range []*DispatchIntent{orphan, noInstance} {
		if err := s.EnqueueDispatchIntent(ctx, intent); err != nil {
			t.Fatalf("enqueue dispatch intent: %v", err)
		}
	}
	staleReadyKey, err := dispatchReadyKey(stale.ExecutionID, stale.CapabilityID, stale.AttemptID)
	if err != nil {
		t.Fatalf("stale ready key: %v", err)
	}
	if err := store.Put(ctx, staleReadyKey, []byte("missing-intent")); err != nil {
		t.Fatalf("write stale ready key: %v", err)
	}
	// Preserve the orphan's valid index pointer so discovery can remove its
	// durable intent as well as both ready-index generations. The stale candidate
	// deliberately has a corrupt pointer and can only be retired itself.
	orphanKey, err := dispatchIntentKey(orphan.ExecutionID, orphan.CapabilityID, orphan.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	orphanScopedKey, err := dispatchReadyInstanceKey("inst_test", orphan.ExecutionID, orphan.CapabilityID, orphan.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, orphanScopedKey, []byte(orphanKey)); err != nil {
		t.Fatalf("write orphan scoped ready key: %v", err)
	}
	staleScopedKey, err := dispatchReadyInstanceKey("inst_test", stale.ExecutionID, stale.CapabilityID, stale.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	staleIntentKey, err := dispatchIntentKey(stale.ExecutionID, stale.CapabilityID, stale.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, staleScopedKey, []byte(staleIntentKey)); err != nil {
		t.Fatalf("write stale scoped ready key: %v", err)
	}

	claimed, err := s.ClaimReadyDispatchIntents(ctx, "inst_test", "reconciler", time.Minute, 10)
	if err != nil {
		t.Fatalf("claim ready dispatch intents: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("claimed %d intents, want 0 for unattributed records", len(claimed))
	}
	if _, err := readDispatchIntent(t, store, orphan); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("orphan intent = %v, want cleanup as ErrNotFound", err)
	}
	if _, err := store.Get(ctx, staleReadyKey); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("stale legacy ready index = %v, want cleanup", err)
	}
	scopedPrefix, err := dispatchReadyInstancePrefix("inst_test")
	if err != nil {
		t.Fatal(err)
	}
	if keys, err := store.List(ctx, scopedPrefix); err != nil || len(keys) != 0 {
		t.Fatalf("malformed scoped candidates remain: %v, err=%v", keys, err)
	}
	stored, err := readDispatchIntent(t, store, noInstance)
	if err != nil {
		t.Fatalf("read intent with no instance: %v", err)
	}
	if stored.Owner != "" || stored.LeaseExpiresAt != nil {
		t.Fatalf("unattributed intent %s was written: owner %q, lease %v", noInstance.ExecutionID, stored.Owner, stored.LeaseExpiresAt)
	}
}

func TestClaimReadyDispatchIntentsUsesInstanceScopedIndex(t *testing.T) {
	ctx := context.Background()
	base := openTestStore(t)
	setup := NewExecutionStore(base)
	for i := 0; i < 300; i++ {
		id := fmt.Sprintf("exec_000_foreign_%03d", i)
		intent := dispatchIntentForInstanceID(t, setup, id, "inst_foreign")
		if err := setup.EnqueueDispatchIntent(ctx, intent); err != nil {
			t.Fatalf("enqueue foreign intent %d: %v", i, err)
		}
	}
	own := dispatchIntentForInstanceID(t, setup, "exec_999_owned", "inst_owned")
	if err := setup.EnqueueDispatchIntent(ctx, own); err != nil {
		t.Fatalf("enqueue owned intent: %v", err)
	}

	recorder := &listRecordingStore{Store: base}
	claimStore := NewExecutionStore(recorder)
	claimed, err := claimStore.ClaimReadyDispatchIntents(ctx, "inst_owned", "instance-worker", time.Minute, 1)
	if err != nil {
		t.Fatalf("claim instance-scoped ready intent: %v", err)
	}
	if len(claimed) != 1 || claimed[0].ExecutionID != own.ExecutionID {
		t.Fatalf("claimed = %+v, want only %s", claimed, own.ExecutionID)
	}
	wantPrefix, err := dispatchReadyInstancePrefix("inst_owned")
	if err != nil {
		t.Fatal(err)
	}
	if got := recorder.listedPrefixes(); len(got) != 0 {
		t.Fatalf("claim used unbounded List prefixes: %v", got)
	}
	if got := recorder.pageLimits(); len(got) != 1 || got[0] != 1 {
		t.Fatalf("instance-scoped page limits = %v, want [1]", got)
	}
	keys, err := base.List(ctx, wantPrefix)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 {
		t.Fatalf("owned scoped index entries = %d, want 1", len(keys))
	}
}

func TestAdoptBackfillsInstanceScopedDispatchReadyIndex(t *testing.T) {
	ctx := context.Background()
	base := openTestStore(t)
	store := NewExecutionStore(base)
	intent := dispatchIntentForInstance(t, store, "inst_migrated")
	intentKey, err := dispatchIntentKey(intent.ExecutionID, intent.CapabilityID, intent.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	legacyKey, err := dispatchReadyKey(intent.ExecutionID, intent.CapabilityID, intent.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(intent)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a pre-upgrade durable intent that has only the legacy global index.
	if err := base.Put(ctx, intentKey, encoded); err != nil {
		t.Fatal(err)
	}
	if err := base.Put(ctx, legacyKey, []byte(intentKey)); err != nil {
		t.Fatal(err)
	}
	execution, err := store.Get(ctx, intent.ExecutionID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Adopt(ctx, execution); err != nil {
		t.Fatalf("adopt legacy execution: %v", err)
	}
	prefix, err := dispatchReadyInstancePrefix("inst_migrated")
	if err != nil {
		t.Fatal(err)
	}
	keys, err := base.List(ctx, prefix)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 {
		t.Fatalf("backfilled scoped keys = %v, want one", keys)
	}
	claimed, err := store.ClaimReadyDispatchIntents(ctx, "inst_migrated", "migration-worker", time.Minute, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 1 || claimed[0].ExecutionID != intent.ExecutionID {
		t.Fatalf("claim after adoption = %+v, want migrated intent", claimed)
	}
}

func TestClearDispatchIntentsRemovesInstanceScopedIndex(t *testing.T) {
	ctx := context.Background()
	base := openTestStore(t)
	store := NewExecutionStore(base)
	intent := dispatchIntentForInstance(t, store, "inst_clear_scoped")
	if err := store.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatal(err)
	}
	prefix, err := dispatchReadyInstancePrefix("inst_clear_scoped")
	if err != nil {
		t.Fatal(err)
	}
	before, err := base.List(ctx, prefix)
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != 1 {
		t.Fatalf("scoped keys before clear = %v, want one", before)
	}
	if err := store.ClearDispatchIntents(ctx, intent.ExecutionID); err != nil {
		t.Fatal(err)
	}
	after, err := base.List(ctx, prefix)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != 0 {
		t.Fatalf("scoped keys after clear = %v, want none", after)
	}
}

func TestClaimReadyDispatchIntentsRejectsEmptyInstanceID(t *testing.T) {
	listed := false
	store := &faultStore{list: func(string) ([]string, error) {
		listed = true
		return nil, errInjected
	}}
	s := NewExecutionStore(store)

	claimed, err := s.ClaimReadyDispatchIntents(context.Background(), "", "reconciler", time.Minute, 10)
	if claimed != nil {
		t.Fatalf("claimed = %v, want nil", claimed)
	}
	if err == nil || err.Error() != "instance ID is required" {
		t.Fatalf("error = %v, want the instance ID validation error", err)
	}
	if listed {
		t.Fatal("dispatch intents were listed before the instance ID was validated")
	}
}
