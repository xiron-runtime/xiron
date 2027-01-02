package instance

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/assembly"
	"github.com/xiron-runtime/xiron/shared/types/protocol"
	shared "github.com/xiron-runtime/xiron/shared/types/core"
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


type blockingRenewStore struct {
	storage.Store
	started chan struct{}
	release chan struct{}
	err error
}

func (s *blockingRenewStore) RenewOwnerLease(ctx context.Context, ownerID string, role storage.OwnerRole) (*storage.OwnerLeaseModel, error) {
	close(s.started)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.release:
		if s.err != nil {
			return nil, s.err
		}
		return s.Store.RenewOwnerLease(ctx, ownerID, role)
	}
}

func TestManagerStaleHeartbeatCannotRestoreInvalidatedLease(t *testing.T) {
	ctx := context.Background()
	base := newTestStore(t)
	store := &blockingRenewStore{
		Store: base,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	t.Cleanup(func() { _ = manager.Close(context.Background()) })

	result := make(chan bool, 1)
	go func() { result <- manager.renewOwnerLease(ctx) }()
	<-store.started

	// Simulate a transaction-level fencing conflict while the heartbeat's
	// store renewal is still in flight. The late renewal response belongs to
	// the pre-invalidation epoch and must be discarded.
	manager.setOwnerLease(nil)
	close(store.release)

	if renewed := <-result; renewed {
		t.Fatal("stale heartbeat reported success after ownership invalidation")
	}
	if lease := manager.ownerLeaseSnapshot(); lease != nil {
		t.Fatalf("stale heartbeat restored invalidated owner lease: %+v", lease)
	}
}


func TestStaleHeartbeatConflictCannotInvalidateNewerLease(t *testing.T) {
	ctx := context.Background()
	base := newTestStore(t)
	store := &blockingRenewStore{
		Store: base,
		started: make(chan struct{}),
		release: make(chan struct{}),
		err: storage.ErrOwnerConflict,
	}
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	t.Cleanup(func() { _ = manager.Close(context.Background()) })

	original := manager.ownerLeaseSnapshot()
	if original == nil {
		t.Fatal("manager did not acquire owner lease")
	}
	result := make(chan bool, 1)
	go func() { result <- manager.renewOwnerLease(ctx) }()
	<-store.started

	// Publish a newer lease epoch while the old heartbeat is blocked. The
	// delayed conflict must be scoped to the epoch that issued the request.
	newer := *original
	newer.Revision++
	manager.setOwnerLease(&newer)
	close(store.release)

	if renewed := <-result; !renewed {
		t.Fatal("stale conflicting heartbeat stopped the newer ownership heartbeat")
	}
	got := manager.ownerLeaseSnapshot()
	if got == nil || got.Revision != newer.Revision || got.OwnerID != newer.OwnerID {
		t.Fatalf("stale conflict invalidated newer lease: got %+v, want revision %d", got, newer.Revision)
	}
}


func TestStaleRuntimeConflictCallbackCannotInvalidateNewerLease(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	t.Cleanup(func() { _ = manager.Close(ctx) })

	oldLease := manager.ownerLeaseSnapshot()
	if oldLease == nil {
		t.Fatal("manager did not acquire owner lease")
	}
	onConflict := manager.ownerConflictHandler(oldLease)

	newLease := *oldLease
	newLease.Revision++
	manager.setOwnerLease(&newLease)
	onConflict(storage.ErrOwnerConflict)

	got := manager.ownerLeaseSnapshot()
	if got == nil || got.OwnerID != newLease.OwnerID || got.Revision != newLease.Revision {
		t.Fatalf("stale runtime callback invalidated newer lease: got %+v, want revision %d", got, newLease.Revision)
	}
}


func TestStaleHeartbeatResponseInvalidatesExpiredCurrentLease(t *testing.T) {
	for _, testCase := range []struct {
		name string
		err  error
	}{
		{name: "conflict", err: storage.ErrOwnerConflict},
		{name: "transient", err: errors.New("temporary renewal failure")},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := context.Background()
			base := newTestStore(t)
			store := &blockingRenewStore{
				Store: base,
				started: make(chan struct{}),
				release: make(chan struct{}),
				err: testCase.err,
			}
			manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
			if err != nil {
				t.Fatalf("create manager: %v", err)
			}
			t.Cleanup(func() { _ = manager.Close(context.Background()) })
			key := protocol.InstanceKey{AssemblyID: "sys_expired_stale_heartbeat_" + testCase.name, Version: "1.0.0", Hash: "expired_stale_heartbeat_" + testCase.name}
			registerRecoveryAssembly(t, store, key, shared.ID("cap_expired_stale_heartbeat_"+testCase.name))
			inst, created, err := manager.GetOrCreate(ctx, key)
			if err != nil || !created {
				t.Fatalf("GetOrCreate created=%v err=%v", created, err)
			}

			original := manager.ownerLeaseSnapshot()
			if original == nil {
				t.Fatal("manager did not acquire owner lease")
			}
			result := make(chan bool, 1)
			go func() { result <- manager.renewOwnerLease(ctx) }()
			<-store.started

			expired := *original
			expired.Revision++
			expired.LeaseExpiresAt = time.Now().Add(-time.Second)
			manager.setOwnerLease(&expired)
			close(store.release)

			if continued := <-result; continued {
				t.Fatal("heartbeat continued with an expired current lease")
			}
			if got := manager.ownerLeaseSnapshot(); got != nil {
				t.Fatalf("expired current lease remained cached: %+v", got)
			}
			waitFor(t, 5*time.Second, func() bool { return inst.Status() == StatusFailed },
				"live instance was not failed after current lease expiry")
		})
	}
}


func TestManagerHeartbeatCannotAdoptDifferentLeaseEpoch(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	t.Cleanup(func() { _ = manager.Close(ctx) })

	original := manager.ownerLeaseSnapshot()
	if original == nil {
		t.Fatal("manager did not acquire owner lease")
	}
	unexpected := *original
	unexpected.Revision++

	if continued := manager.replaceOwnerLease(original, &unexpected); continued {
		t.Fatal("heartbeat accepted a response with a different fencing revision")
	}
	if got := manager.ownerLeaseSnapshot(); got != nil {
		t.Fatalf("unexpected lease epoch remained cached: %+v", got)
	}
}


func TestManagerHeartbeatDoesNotPublishExpiredRenewal(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	t.Cleanup(func() { _ = manager.Close(ctx) })

	original := manager.ownerLeaseSnapshot()
	if original == nil {
		t.Fatal("manager did not acquire owner lease")
	}
	expired := *original
	expired.LeaseExpiresAt = time.Now().Add(-time.Second)

	if continued := manager.replaceOwnerLease(original, &expired); continued {
		t.Fatal("heartbeat continued after receiving an expired renewal")
	}
	if got := manager.ownerLeaseSnapshot(); got != nil {
		t.Fatalf("expired renewal remained cached: %+v", got)
	}
}
