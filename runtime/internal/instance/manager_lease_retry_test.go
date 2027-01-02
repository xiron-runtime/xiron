package instance

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"sync/atomic"

	"github.com/xiron-runtime/xiron/runtime/internal/assembly"
	"github.com/xiron-runtime/xiron/runtime/internal/storage"
)

var errInjectedOwnerLeaseRelease = errors.New("injected owner lease release failure")

type releaseFailStore struct {
	storage.Store
	fail atomic.Bool
}

type releaseFailTx struct {
	storage.Tx
	store *releaseFailStore
}

func (tx *releaseFailTx) Put(ctx context.Context, key string, data []byte) error {
	if tx.store.fail.Load() && key == storage.OwnerLeaseKey {
		var lease storage.OwnerLeaseModel
		if err := json.Unmarshal(data, &lease); err == nil && lease.OwnerID == "" {
			return errInjectedOwnerLeaseRelease
		}
	}
	return tx.Tx.Put(ctx, key, data)
}

func (s *releaseFailStore) WithTx(ctx context.Context, fn func(storage.Tx) error) error {
	return s.Store.WithTx(ctx, func(tx storage.Tx) error {
		return fn(&releaseFailTx{Tx: tx, store: s})
	})
}

func TestManagerCloseRestartsHeartbeatAfterLeaseReleaseFailure(t *testing.T) {
	ctx := context.Background()
	base := newTestStore(t)
	store := &releaseFailStore{Store: base}
	store.fail.Store(true)
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	t.Cleanup(func() {
		store.fail.Store(false)
		_ = manager.Close(context.Background())
	})
	lease := manager.ownerLeaseSnapshot()
	if lease == nil || lease.Revision == 0 {
		t.Fatal("manager did not acquire owner lease")
	}
	oldDone := manager.leaseDone
	if err := manager.Close(ctx); !errors.Is(err, errInjectedOwnerLeaseRelease) {
		t.Fatalf("Close with injected release failure = %v, want injected release error", err)
	}
	if manager.leaseDone == oldDone {
		t.Fatal("Close did not restart the owner heartbeat after release failure")
	}
	if got := manager.ownerLeaseSnapshot(); got == nil || got.Revision != lease.Revision {
		t.Fatalf("owner lease after failed release = %+v, want retained revision %d", got, lease.Revision)
	}
	if err := store.Store.ClaimFencing(ctx, manager.ownerID, lease.Revision); err != nil {
		t.Fatalf("retained lease is no longer authoritative after failed release: %v", err)
	}

	store.fail.Store(false)
	if err := manager.Close(ctx); err != nil {
		t.Fatalf("retry Close after release recovery: %v", err)
	}
	if got := manager.ownerLeaseSnapshot(); got != nil {
		t.Fatalf("owner lease after successful retry = %+v, want nil", got)
	}
}

func TestManagerHeartbeatStartIsIdempotentWhileRunning(t *testing.T) {
	store := newTestStore(t)
	manager, err := NewManager(context.Background(), 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	t.Cleanup(func() { _ = manager.Close(context.Background()) })

	generation := manager.leaseDone
	if generation == nil {
		t.Fatal("manager did not start owner heartbeat")
	}
	manager.startOwnerLeaseHeartbeat()
	if manager.leaseDone != generation {
		t.Fatal("starting heartbeat twice replaced an active generation")
	}
}
