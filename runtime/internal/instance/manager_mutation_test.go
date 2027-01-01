package instance

import (
	"context"
	"errors"
	"testing"

	"github.com/xiron-runtime/xiron/runtime/internal/assembly"
)

func TestManagerMutationGateDoesNotConsumeTokenAfterCancellation(t *testing.T) {
	manager := &Manager{mutationGate: make(chan struct{}, 1)}
	manager.mutationGate <- struct{}{}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := manager.acquireMutation(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("acquireMutation with cancelled context = %v, want context.Canceled", err)
	}

	// The cancelled attempt must return the token rather than strand every
	// subsequent manager mutation behind an empty semaphore.
	release, err := manager.acquireMutation(context.Background())
	if err != nil {
		t.Fatalf("acquireMutation after cancelled attempt: %v", err)
	}
	release()
}

func TestManagerCloseCancelledBeforeGateLeavesManagerOpen(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	lease := manager.ownerLeaseSnapshot()
	if lease == nil || lease.Revision == 0 {
		t.Fatal("manager did not acquire owner lease")
	}

	closeCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := manager.Close(closeCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Close with cancelled context = %v, want context.Canceled", err)
	}
	manager.mu.RLock()
	closing, closed := manager.closing, manager.closed
	manager.mu.RUnlock()
	if closing || closed {
		t.Fatalf("cancelled Close changed lifecycle state: closing=%v closed=%v", closing, closed)
	}
	if got := manager.ownerLeaseSnapshot(); got == nil || got.Revision != lease.Revision {
		t.Fatalf("cancelled Close changed owner lease: got %+v, want revision %d", got, lease.Revision)
	}

	if err := manager.Close(ctx); err != nil {
		t.Fatalf("Close after cancelled attempt: %v", err)
	}
}
