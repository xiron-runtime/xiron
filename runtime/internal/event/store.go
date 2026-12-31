package event

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	"github.com/xiron-runtime/xiron/shared/types/core"
)

// ErrInvalidEvent identifies an event that cannot be encoded for persistence.
// Retrying such an event cannot succeed and would permanently block the event stream.
var ErrInvalidEvent = errors.New("invalid event")

type persistedEvent struct {
	EventID       core.ID         `json:"event_id"`
	Type          Type            `json:"type"`
	CorrelationID core.ID         `json:"correlation_id"`
	ExecutionID   core.ID         `json:"execution_id"`
	CapabilityID  core.ID         `json:"capability_id"`
	OccurredAt    int64           `json:"occurred_at"`
	Payload       json.RawMessage `json:"payload"`
}

type Store struct {
	store storage.Store
}

func NewStore(store storage.Store) *Store {
	return &Store{store: store}
}

func (s *Store) Save(ctx context.Context, evt Event) error {
	key, data, err := s.encode(evt)
	if err != nil {
		return err
	}
	return s.store.Put(ctx, key, data)
}

// SaveFenced appends an event only while the caller still holds the current
// store-wide execution-owner fencing revision. Durable event history must not
// accept writes from a stale process after ownership transfers.
func (s *Store) SaveFenced(ctx context.Context, evt Event, ownerID string, revision uint64) error {
	if ownerID == "" || revision == 0 {
		return fmt.Errorf("event persistence requires an owner fencing identity")
	}
	key, data, err := s.encode(evt)
	if err != nil {
		return err
	}
	return s.store.WithTx(ctx, func(tx storage.Tx) error {
		if err := storage.ClaimFencingTx(ctx, tx, ownerID, revision); err != nil {
			return err
		}
		return tx.Put(ctx, key, data)
	})
}

func (s *Store) encode(evt Event) (string, []byte, error) {
	payload, err := json.Marshal(evt.Payload)
	if err != nil {
		return "", nil, fmt.Errorf("%w: marshal payload: %v", ErrInvalidEvent, err)
	}

	pe := persistedEvent{
		EventID:       evt.Metadata.EventID,
		Type:          evt.Type,
		CorrelationID: evt.Metadata.CorrelationID,
		ExecutionID:   evt.Metadata.ExecutionID,
		CapabilityID:  evt.Metadata.CapabilityID,
		OccurredAt:    evt.Metadata.OccurredAt.UnixNano(),
		Payload:       payload,
	}

	data, err := json.Marshal(pe)
	if err != nil {
		return "", nil, fmt.Errorf("%w: marshal persisted event: %v", ErrInvalidEvent, err)
	}

	key, err := s.key(evt.Metadata.ExecutionID, evt.Metadata.EventID)
	if err != nil {
		return "", nil, fmt.Errorf("%w: event key: %v", ErrInvalidEvent, err)
	}

	return key, data, nil
}

func (s *Store) List(ctx context.Context, executionID core.ID) ([]Event, error) {
	prefix, err := storage.Prefix("events", string(executionID))
	if err != nil {
		return nil, err
	}
	keys, err := s.store.List(ctx, prefix)
	if err != nil {
		return nil, err
	}

	events := make([]Event, 0, len(keys))
	for _, key := range keys {
		evt, err := s.load(ctx, key)
		if err != nil {
			return nil, fmt.Errorf("load event %q: %w", key, err)
		}
		events = append(events, evt)
	}

	// Event IDs are millisecond-precise; a burst of events within one
	// millisecond can store out of order. Sort by the nanosecond occurrence
	// time, breaking ties by event ID, so history is always chronological.
	sort.SliceStable(events, func(i, j int) bool {
		if !events[i].Metadata.OccurredAt.Equal(events[j].Metadata.OccurredAt) {
			return events[i].Metadata.OccurredAt.Before(events[j].Metadata.OccurredAt)
		}
		return events[i].Metadata.EventID < events[j].Metadata.EventID
	})

	return events, nil
}

func (s *Store) ListAfter(ctx context.Context, executionID core.ID, afterEventID core.ID) ([]Event, error) {
	all, err := s.List(ctx, executionID)
	if err != nil {
		return nil, err
	}

	if afterEventID == "" {
		return all, nil
	}

	for i, evt := range all {
		if evt.Metadata.EventID == afterEventID {
			return all[i+1:], nil
		}
	}

	return nil, nil
}

func (s *Store) load(ctx context.Context, key string) (Event, error) {
	data, err := s.store.Get(ctx, key)
	if err != nil {
		return Event{}, err
	}

	var pe persistedEvent
	if err := json.Unmarshal(data, &pe); err != nil {
		return Event{}, fmt.Errorf("unmarshal persisted event: %w", err)
	}

	return Event{
		Type: pe.Type,
		Metadata: Metadata{
			EventID:       pe.EventID,
			ExecutionID:   pe.ExecutionID,
			CorrelationID: pe.CorrelationID,
			CapabilityID:  pe.CapabilityID,
			OccurredAt:    time.Unix(0, pe.OccurredAt).UTC(),
		},
		Payload: pe.Payload,
	}, nil
}

func (s *Store) key(executionID, eventID core.ID) (string, error) {
	return storage.Key("events", string(executionID), string(eventID))
}

// DeleteExecution removes every persisted event recorded for the execution.
// The listing and deletes run in one transaction so a failure cannot leave a
// partially deleted history.
func (s *Store) DeleteExecution(ctx context.Context, executionID core.ID) error {
	prefix, err := storage.Prefix("events", string(executionID))
	if err != nil {
		return err
	}
	return s.store.WithTx(ctx, func(tx storage.Tx) error {
		keys, err := tx.List(ctx, prefix)
		if err != nil {
			return err
		}
		for _, key := range keys {
			if err := tx.Delete(ctx, key); err != nil {
				return fmt.Errorf("delete event %q: %w", key, err)
			}
		}
		return nil
	})
}

// unixNanoToTime intentionally deleted; time.Unix is used directly in load.
