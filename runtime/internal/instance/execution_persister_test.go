package instance

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/storage"
)

func TestRetryPersistenceCommitsAfterTransientFailures(t *testing.T) {
	var attempts atomic.Int32
	err := retryPersistence(context.Background(), func() error {
		if attempts.Add(1) <= 3 {
			return errors.New("temporary storage outage")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("retryPersistence() error = %v", err)
	}
	if got := attempts.Load(); got != 4 {
		t.Fatalf("attempt count = %d, want 4", got)
	}
}

func TestRetryPersistenceStopsOnContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var attempts atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- retryPersistence(ctx, func() error {
			attempts.Add(1)
			return errors.New("storage unavailable")
		})
	}()
	deadline := time.After(time.Second)
	for attempts.Load() == 0 {
		select {
		case <-deadline:
			t.Fatal("persistence was not attempted")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("retry error = %v, want context cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("retry did not stop after cancellation")
	}
}

func TestRetryPersistenceDoesNotRetryOwnerConflict(t *testing.T) {
	var attempts atomic.Int32
	err := retryPersistence(context.Background(), func() error {
		attempts.Add(1)
		return storage.ErrOwnerConflict
	})
	if !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("retry error = %v, want owner conflict", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("attempt count = %d, want 1 for permanent ownership loss", got)
	}
}


func TestRetryPersistenceStopsOnUnsupportedFencedRepository(t *testing.T) {
	var attempts atomic.Int32
	err := retryPersistence(context.Background(), func() error {
		attempts.Add(1)
		return ErrExecutionPersistenceUnsupported
	})
	if !errors.Is(err, ErrExecutionPersistenceUnsupported) {
		t.Fatalf("retry error = %v, want unsupported fenced persistence", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("attempt count = %d, want 1 for unsupported repository", got)
	}
}
