package instance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/contracts"
	"github.com/xiron-runtime/xiron/runtime/internal/event"
	executionmodel "github.com/xiron-runtime/xiron/runtime/internal/execution"
	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	shared "github.com/xiron-runtime/xiron/shared/types/core"
)

// stateChangingEventTypes are the event kinds after which an execution
// snapshot must be flushed to the execution store. Log records are excluded:
// they carry no execution state and are already persisted by the event store.
// Retries are excluded for the same reason: a re-attempt does not change which
// capability is running.
//
// A cancellation counts as state-changing. A capability stopped by a sibling's
// failure reaches a terminal capability status through this path, and without a
// flush that status would only ever exist in memory and be lost on restart.
var stateChangingEventTypes = []event.Type{
	event.ExecutionStarted,
	event.CapabilityReady,
	event.CapabilityStarted,
	event.CapabilityCompleted,
	event.CapabilityFailed,
	event.CapabilityCancelled,
	event.CapabilityDetached,
	event.ExecutionCompleted,
	event.ExecutionFailed,
	event.ExecutionCancelled,
}

// executionPersister keeps the durable execution snapshot aligned with the
// in-memory execution by saving it whenever a state-changing event is
// observed. It is the only writer of execution snapshots beyond the initial
// Add; the scheduler and engine remain persistence free.
var ErrExecutionPersistenceUnsupported = errors.New("execution repository does not support fenced persistence")

type executionPersister struct {
	store         contracts.ExecutionRepository
	ownerID       string
	leaseRevision uint64
	events        event.Subscription
}

func newExecutionPersister(bus *event.Bus, store contracts.ExecutionRepository, ownerID string, leaseRevision uint64) (*executionPersister, error) {
	if bus == nil || store == nil {
		return nil, fmt.Errorf("event bus and execution repository are required")
	}
	if (ownerID == "") != (leaseRevision == 0) {
		return nil, fmt.Errorf("execution persister owner ID and lease revision must be supplied together")
	}
	events, err := bus.Subscribe(event.All, 256)
	if err != nil {
		return nil, err
	}
	return &executionPersister{store: store, ownerID: ownerID, leaseRevision: leaseRevision, events: events}, nil
}

func (p *executionPersister) Run(ctx context.Context) error {
	defer p.events.Close()
	for {
		select {
		case <-ctx.Done():
			return nil
		case received, open := <-p.events.Events():
			if !open {
				return nil
			}
			if !isStateChanging(received.Type) {
				continue
			}
			if err := p.persistUntilCommitted(ctx, received.Metadata.ExecutionID); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				slog.Error("persist execution snapshot stopped retrying",
					slog.String("execution_id", string(received.Metadata.ExecutionID)),
					slog.String("error", err.Error()),
				)
				return err
			}
		}
	}
}

func isStateChanging(eventType event.Type) bool {
	for _, candidate := range stateChangingEventTypes {
		if eventType == candidate {
			return true
		}
	}
	return false
}

// persistUntilCommitted retries transient repository failures without dropping
// the event that triggered persistence. Every attempt reloads the latest
// snapshot, coalescing events accumulated during an outage into a fresh write.
// Keeping the consumer blocked also applies backpressure to publishers instead
// of silently losing state-changing notifications.
func (p *executionPersister) persistUntilCommitted(ctx context.Context, executionID shared.ID) error {
	return retryPersistence(ctx, func() error {
		execution, err := p.store.Get(ctx, executionID)
		if errors.Is(err, storage.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if p.leaseRevision != 0 {
			fenced, ok := p.store.(interface {
				SaveTransition(context.Context, *executionmodel.Execution, []*executionmodel.DispatchIntent, string, uint64) error
			})
			if !ok {
				return ErrExecutionPersistenceUnsupported
			}
			return fenced.SaveTransition(ctx, execution, nil, p.ownerID, p.leaseRevision)
		}
		return p.store.Save(ctx, execution)
	})
}

// retryPersistence uses capped exponential backoff and remains interruptible by
// instance shutdown. The final error is retained with the cancellation cause
// for diagnostics when a retry loop is deliberately stopped.
func retryPersistence(ctx context.Context, persist func() error) error {
	const initialBackoff = 25 * time.Millisecond
	const maximumBackoff = time.Second
	backoff := initialBackoff
	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return errors.Join(lastErr, err)
		}
		if err := persist(); err == nil {
			return nil
		} else {
			lastErr = err
			// These errors are deterministic for the current operation or
			// ownership epoch. Repeating the same write cannot make progress.
			if errors.Is(err, storage.ErrOwnerConflict) || errors.Is(err, event.ErrInvalidEvent) || errors.Is(err, ErrExecutionPersistenceUnsupported) {
				return err
			}
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return errors.Join(lastErr, ctx.Err())
		case <-timer.C:
		}
		backoff *= 2
		if backoff > maximumBackoff {
			backoff = maximumBackoff
		}
	}
}
