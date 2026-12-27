package instance

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/storage"
)

var errMetadata = errors.New("injected metadata failure")

type metadataFaultStore struct {
	get  func(string) ([]byte, error)
	list func(string) ([]string, error)
}

func (f *metadataFaultStore) Get(_ context.Context, key string) ([]byte, error) {
	if f.get != nil {
		return f.get(key)
	}
	return nil, storage.ErrNotFound
}

func (f *metadataFaultStore) Put(context.Context, string, []byte) error { return nil }
func (f *metadataFaultStore) Delete(context.Context, string) error      { return nil }

func (f *metadataFaultStore) CompareAndSwap(context.Context, string, []byte, []byte) error {
	return storage.ErrNotFound
}

func (f *metadataFaultStore) List(_ context.Context, prefix string) ([]string, error) {
	if f.list != nil {
		return f.list(prefix)
	}
	return nil, nil
}

func (f *metadataFaultStore) WithTx(ctx context.Context, fn func(storage.Tx) error) error {
	return fn(f)
}

func (f *metadataFaultStore) WithTimer(ctx context.Context, fn func(storage.TimerTx) error) error {
	return fn(f)
}

func (f *metadataFaultStore) PutTimer(context.Context, string, time.Time, []byte) error { return nil }

func (f *metadataFaultStore) GetTimer(context.Context, string) ([]byte, error) {
	return nil, storage.ErrTimerNotFound
}

func (f *metadataFaultStore) DeleteTimer(context.Context, string) error { return nil }

func (f *metadataFaultStore) DeleteTimerOwned(context.Context, string, string) (bool, error) {
	return false, nil
}

func (f *metadataFaultStore) DeleteTimerOwnedBefore(context.Context, string, string, time.Time) (bool, error) {
	return false, nil
}

func (f *metadataFaultStore) ListTimers(context.Context, string) ([]string, error) { return nil, nil }

func (f *metadataFaultStore) ClaimTimerExpected(context.Context, string, string, time.Duration, time.Time, []byte) (bool, error) {
	return false, nil
}

func (f *metadataFaultStore) ClaimTimer(context.Context, string, string, time.Duration) (bool, error) {
	return false, nil
}

func (f *metadataFaultStore) RenewTimer(context.Context, string, string, time.Duration) (bool, error) {
	return false, nil
}

func (f *metadataFaultStore) DueTimers(context.Context, time.Time, int) ([]storage.Timer, error) {
	return nil, nil
}

func (f *metadataFaultStore) Ping(context.Context) error { return nil }
func (f *metadataFaultStore) Close() error               { return nil }

func (f *metadataFaultStore) AcquireOwnerLease(context.Context, string, storage.OwnerRole) (*storage.OwnerLeaseModel, error) {
	return nil, nil
}

func (f *metadataFaultStore) RenewOwnerLease(context.Context, string, storage.OwnerRole) (*storage.OwnerLeaseModel, error) {
	return nil, nil
}

func (f *metadataFaultStore) ReleaseOwnerLease(context.Context, string, uint64) error { return nil }

func (f *metadataFaultStore) ClaimFencing(context.Context, string, uint64) error { return nil }

func (f *metadataFaultStore) ClaimFencingByOwner(context.Context, string) error { return nil }

func TestMetadataSaveFencedRejectsExpiredOwner(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	lease, err := raw.AcquireOwnerLease(ctx, "owner-save", storage.OwnerRoleProject)
	if err != nil {
		t.Fatal(err)
	}
	ms := newMetadataStore(raw)

	lease.LeaseExpiresAt = time.Now().UTC().Add(-time.Second)
	encoded, err := json.Marshal(lease)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Put(ctx, storage.OwnerLeaseKey, encoded); err != nil {
		t.Fatal(err)
	}

	rec := metadata{ID: "inst_stale_save", Status: StatusRunning}
	if err := ms.SaveFenced(ctx, rec, "owner-save", lease.Revision); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("SaveFenced error = %v, want owner conflict", err)
	}
	if _, err := ms.Get(ctx, rec.ID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("stale owner wrote metadata: Get error = %v", err)
	}
}

func TestMetadataDeleteFencedRejectsExpiredOwner(t *testing.T) {
	ctx := context.Background()
	raw := storage.NewMemoryStore()
	ms := newMetadataStore(raw)
	rec := metadata{ID: "inst_stale_delete", Status: StatusRunning}
	if err := ms.Save(ctx, rec); err != nil {
		t.Fatal(err)
	}
	lease, err := raw.AcquireOwnerLease(ctx, "owner-delete", storage.OwnerRoleProject)
	if err != nil {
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
	if err := ms.DeleteFenced(ctx, rec.ID, "owner-delete", lease.Revision); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("DeleteFenced error = %v, want owner conflict", err)
	}
	if _, err := ms.Get(ctx, rec.ID); err != nil {
		t.Fatalf("stale owner deleted metadata: Get error = %v", err)
	}
}

func TestMetadataGetSurfacesBackendFailure(t *testing.T) {
	ms := newMetadataStore(&metadataFaultStore{get: func(string) ([]byte, error) { return nil, errMetadata }})
	if _, err := ms.Get(context.Background(), "inst_a"); !errors.Is(err, errMetadata) {
		t.Fatalf("Get error = %v, want injected failure", err)
	}
}

func TestMetadataGetReportsDecodeFailureAsError(t *testing.T) {
	ms := newMetadataStore(&metadataFaultStore{get: func(string) ([]byte, error) { return []byte("{not json"), nil }})
	if _, err := ms.Get(context.Background(), "inst_a"); err == nil || errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("Get malformed metadata = %v, want a decode error", err)
	}
}

func TestMetadataListSurfacesBackendFailure(t *testing.T) {
	ms := newMetadataStore(&metadataFaultStore{list: func(string) ([]string, error) { return nil, errMetadata }})
	if _, err := ms.List(context.Background()); !errors.Is(err, errMetadata) {
		t.Fatalf("List error = %v, want injected failure", err)
	}
}

func TestMetadataListReportsMalformedKey(t *testing.T) {
	ms := newMetadataStore(&metadataFaultStore{list: func(string) ([]string, error) {
		return []string{"other/inst_a"}, nil
	}})
	if _, err := ms.List(context.Background()); err == nil {
		t.Fatal("List with malformed key succeeded")
	}
}
