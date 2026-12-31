package event

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	"github.com/xiron-runtime/xiron/runtime/internal/storage/sqlite"
	"github.com/xiron-runtime/xiron/shared/types/core"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := sqlite.New(context.Background(), storage.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return NewStore(s)
}

func TestSaveRejectsUnencodablePayload(t *testing.T) {
	store := newTestStore(t)
	evt := New(ExecutionStarted, core.ID("exec_invalid"), "corr", "", map[string]any{"unsupported": make(chan int)})
	if err := store.Save(context.Background(), evt); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("Save error = %v, want ErrInvalidEvent", err)
	}
}

func TestStoreRoundTripAndListAfter(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	execID := core.NewID("exec_")

	first := New(ExecutionStarted, execID, "corr", "", ExecutionStartedPayload{Params: map[string]any{"a": 1}})
	if err := store.Save(ctx, first); err != nil {
		t.Fatal(err)
	}
	second := New(CapabilityStarted, execID, "corr", "svc", CapabilityStartedPayload{})
	if err := store.Save(ctx, second); err != nil {
		t.Fatal(err)
	}
	third := New(CapabilityCompleted, execID, "corr", "svc", CapabilityCompletedPayload{Result: map[string]any{"b": 2}})
	if err := store.Save(ctx, third); err != nil {
		t.Fatal(err)
	}

	all, err := store.List(ctx, execID)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 {
		t.Fatalf("expected 3 events, got %d", len(all))
	}
	// All three share the same millisecond; listing must follow occurrence time.
	if all[0].Metadata.EventID != first.Metadata.EventID {
		t.Fatalf("expected chronological order, first got %s", all[0].Metadata.EventID)
	}
	if all[0].Type != first.Type || all[0].Metadata.CapabilityID != first.Metadata.CapabilityID {
		t.Fatalf("round-trip mismatch: %+v", all[0])
	}
	for i := 1; i < len(all); i++ {
		if all[i].Metadata.OccurredAt.Before(all[i-1].Metadata.OccurredAt) {
			t.Fatalf("events out of order at index %d", i)
		}
	}

	after, err := store.ListAfter(ctx, execID, first.Metadata.EventID)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != 2 {
		t.Fatalf("expected 2 events after cursor, got %d", len(after))
	}
	if after[0].Metadata.EventID != second.Metadata.EventID {
		t.Fatalf("expected second first after cursor, got %s", after[0].Metadata.EventID)
	}
}

func TestListReportsMalformedPersistedEvent(t *testing.T) {
	ctx := context.Background()
	raw, err := sqlite.New(ctx, storage.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })

	store := NewStore(raw)
	execID := core.ID("exec_malformed")
	eventID := core.ID("evt_corrupt")

	key, err := storage.Key("events", string(execID), string(eventID))
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Put(ctx, key, []byte("{not valid json")); err != nil {
		t.Fatal(err)
	}

	_, err = store.List(ctx, execID)
	if err == nil {
		t.Fatal("expected List to fail on malformed event")
	}
	if !strings.Contains(err.Error(), key) {
		t.Fatalf("expected error to name key %q, got %v", key, err)
	}
}

func TestListSeparatesPrefixCollidingExecutions(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)

	execA := core.ID("exec_a")
	execAB := core.ID("exec_ab")

	a := newTestEvent(execA)
	if err := store.Save(ctx, a); err != nil {
		t.Fatal(err)
	}
	ab := newTestEvent(execAB)
	if err := store.Save(ctx, ab); err != nil {
		t.Fatal(err)
	}

	listA, err := store.List(ctx, execA)
	if err != nil {
		t.Fatal(err)
	}
	if len(listA) != 1 || listA[0].Metadata.EventID != a.Metadata.EventID {
		t.Fatalf("exec_a returned the wrong events: %+v", listA)
	}

	listAB, err := store.List(ctx, execAB)
	if err != nil {
		t.Fatal(err)
	}
	if len(listAB) != 1 || listAB[0].Metadata.EventID != ab.Metadata.EventID {
		t.Fatalf("exec_ab returned the wrong events: %+v", listAB)
	}
}

func TestSaveFencedRejectsPreemptedOwner(t *testing.T) {
	ctx := context.Background()
	raw, err := sqlite.New(ctx, storage.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	store := NewStore(raw)

	daemon, err := raw.AcquireOwnerLease(ctx, "daemon-owner", storage.OwnerRoleDaemon)
	if err != nil {
		t.Fatalf("acquire daemon lease: %v", err)
	}
	project, err := raw.AcquireOwnerLease(ctx, "project-owner", storage.OwnerRoleProject)
	if err != nil {
		t.Fatalf("preempt daemon with project lease: %v", err)
	}
	if project.Revision <= daemon.Revision {
		t.Fatalf("project revision = %d, want greater than daemon revision %d", project.Revision, daemon.Revision)
	}

	evt := New(ExecutionStarted, core.ID("exec_fenced"), "corr", "", ExecutionStartedPayload{})
	if err := store.SaveFenced(ctx, evt, daemon.OwnerID, daemon.Revision); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("stale SaveFenced error = %v, want owner conflict", err)
	}
	events, err := store.List(ctx, core.ID("exec_fenced"))
	if err != nil {
		t.Fatalf("list events after rejected write: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("stale owner persisted %d events, want none", len(events))
	}

	if err := store.SaveFenced(ctx, evt, project.OwnerID, project.Revision); err != nil {
		t.Fatalf("current owner SaveFenced: %v", err)
	}
	events, err = store.List(ctx, core.ID("exec_fenced"))
	if err != nil {
		t.Fatalf("list events after current-owner write: %v", err)
	}
	if len(events) != 1 || events[0].Metadata.EventID != evt.Metadata.EventID {
		t.Fatalf("current owner persisted events = %+v, want exactly the submitted event", events)
	}
}
