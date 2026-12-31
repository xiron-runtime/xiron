// Package reconciler republishes durable dispatch intents that were committed
// but never announced. It is host-local: each instance owns one reconciler bound
// to its own event bus and its own durable identity.
package reconciler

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
	core "github.com/xiron-runtime/xiron/shared/types/core"
)

// Claimer is the consumer-local dispatch claim port. It deliberately excludes
// CompleteDispatchIntent: the engine owns completion after it executes the
// republished capability.
type Claimer interface {
	// ClaimReadyDispatchIntents claims at most limit ready intents owned by
	// instanceID under a fresh fencing token and lease.
	ClaimReadyDispatchIntentsFenced(ctx context.Context, instanceID core.ID, owner string, lease time.Duration, limit int, runtimeOwnerID string, revision uint64) ([]*executionmodel.DispatchIntent, error)
	// ReleaseDispatchIntent clears a claim held by owner, returning the intent to
	// the discoverable pool.
	ReleaseDispatchIntentFenced(ctx context.Context, executionID, capabilityID, attemptID core.ID, owner, runtimeOwnerID string, revision uint64) error
}

// ExecutionLookup is the narrow read surface needed to assert durable ownership
// and rebuild the capability input for the generic readiness event. It is kept
// separate from Claimer so the claim port carries no other concern.
type ExecutionLookup interface {
	Get(ctx context.Context, executionID core.ID) (*executionmodel.Execution, error)
}

// Config bounds one reconciler. Interval is the ticker cadence, BatchSize caps
// examined ready intents per pass, and Lease is the fencing lease handed to the
// claim primitive. The host supplies all three from the resolved policy and the
// scheduler's validated lease authority.
type Config struct {
	InstanceID    core.ID
	OwnerID       string
	OwnerRevision uint64
	Interval      time.Duration
	BatchSize     int
	Lease         time.Duration
	Logger        *slog.Logger
}

func (c Config) validated() (Config, error) {
	if c.InstanceID == "" {
		return c, fmt.Errorf("dispatch reconciler requires an instance ID")
	}
	if c.OwnerID == "" || c.OwnerRevision == 0 {
		return c, fmt.Errorf("dispatch reconciler requires the current runtime owner fence")
	}
	if c.Interval <= 0 {
		return c, fmt.Errorf("dispatch reconciler interval must be positive")
	}
	if c.BatchSize <= 0 {
		return c, fmt.Errorf("dispatch reconciler batch size must be positive")
	}
	if c.Lease <= 0 {
		return c, fmt.Errorf("dispatch reconciler lease must be positive")
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c, nil
}

// Reconciler claims ready intents owned by one instance and republishes them on
// the bus bound at construction. It performs no state transition: a claim is
// released before its event is published, so a publish failure leaves the work
// discoverable for the next tick.
type Reconciler struct {
	cfg        Config
	claims     Claimer
	executions ExecutionLookup
	bus        contracts.EventBus
}

// New validates cfg and binds a reconciler to one bus. A nil claimer, execution
// lookup, or bus is rejected rather than tolerated at runtime.
func New(cfg Config, claims Claimer, executions ExecutionLookup, bus contracts.EventBus) (*Reconciler, error) {
	validated, err := cfg.validated()
	if err != nil {
		return nil, err
	}
	if claims == nil {
		return nil, fmt.Errorf("dispatch reconciler requires a claim port")
	}
	if executions == nil {
		return nil, fmt.Errorf("dispatch reconciler requires an execution lookup")
	}
	if bus == nil {
		return nil, fmt.Errorf("dispatch reconciler requires an event bus")
	}
	return &Reconciler{
		cfg:        validated,
		claims:     claims,
		executions: executions,
		bus:        bus,
	}, nil
}

// Config returns the validated bounds this reconciler runs with.
func (r *Reconciler) Config() Config {
	return r.cfg
}

// Run wakes on a bounded periodic ticker until ctx is cancelled. There is no
// event-driven wake-up: every pass is the same durable claim-and-republish path,
// so an in-memory publish error cannot become a second dispatch implementation.
func (r *Reconciler) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			// A tick and cancellation can become ready together. Never start a
			// pass with an already-cancelled context: shutdown awaits this loop
			// before closing the store and bus.
			if ctx.Err() != nil {
				return nil
			}
			if err := r.Reconcile(ctx); err != nil {
				if errors.Is(err, context.Canceled) && ctx.Err() != nil {
					return nil
				}
				if errors.Is(err, storage.ErrOwnerConflict) {
					return fmt.Errorf("dispatch reconciliation lost execution ownership: %w", err)
				}
				r.cfg.Logger.Warn("reconcile dispatch intents",
					slog.String("instance", string(r.cfg.InstanceID)),
					slog.String("error", err.Error()))
			}
		}
	}
}

// Reconcile performs one bounded claim-and-republish pass. It generates a new
// fencing token for the pass, claims only intents the store attributes to this
// instance, releases each claim before publishing, and never completes an
// intent. An execution whose durable instance identity disagrees with the claim
// is an invariant violation: the batch stops without a release or a publish.
func (r *Reconciler) Reconcile(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	owner := string(r.cfg.InstanceID) + "/reconciler/" + string(core.NewID("claim_"))
	intents, err := r.claims.ClaimReadyDispatchIntentsFenced(ctx, r.cfg.InstanceID, owner, r.cfg.Lease, r.cfg.BatchSize, r.cfg.OwnerID, r.cfg.OwnerRevision)
	if err != nil {
		return fmt.Errorf("claim dispatch intents: %w", err)
	}

	// Claims cover the whole batch. Track the outstanding tail so cancellation
	// cannot strand work until lease expiry.
	outstanding := make([]*executionmodel.DispatchIntent, 0, len(intents))
	for _, intent := range intents {
		if intent != nil {
			outstanding = append(outstanding, intent)
		}
	}
	removeOutstanding := func(target *executionmodel.DispatchIntent) {
		for i, candidate := range outstanding {
			if candidate.ExecutionID == target.ExecutionID &&
				candidate.CapabilityID == target.CapabilityID &&
				candidate.AttemptID == target.AttemptID {
				outstanding = append(outstanding[:i], outstanding[i+1:]...)
				return
			}
		}
	}
	releaseOutstanding := func(parent context.Context, protected *executionmodel.DispatchIntent) error {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(parent), 5*time.Second)
		defer cancel()
		// Iterate a snapshot because successful releases remove entries from the
		// outstanding slice.
		for _, candidate := range append([]*executionmodel.DispatchIntent(nil), outstanding...) {
			if candidate == nil {
				continue
			}
			if protected != nil &&
				candidate.ExecutionID == protected.ExecutionID &&
				candidate.CapabilityID == protected.CapabilityID &&
				candidate.AttemptID == protected.AttemptID {
				continue
			}
			exec, lookupErr := r.executions.Get(cleanupCtx, candidate.ExecutionID)
			// Cleanup must fail closed. A failed or empty ownership lookup is
			// not evidence that this instance owns the claim; releasing it could
			// mutate another instance's durable dispatch intent.
			if errors.Is(lookupErr, storage.ErrOwnerConflict) {
				return fmt.Errorf("verify outstanding dispatch claim ownership: %w", lookupErr)
			}
			if lookupErr != nil || exec == nil {
				r.cfg.Logger.Warn("retain dispatch claim because ownership could not be verified",
					slog.String("instance", string(r.cfg.InstanceID)),
					slog.String("execution_id", string(candidate.ExecutionID)),
					slog.Any("lookup_error", lookupErr))
				continue
			}
			if exec.InstanceID != r.cfg.InstanceID {
				r.cfg.Logger.Error("foreign dispatch intent returned by claim",
					slog.String("instance", string(r.cfg.InstanceID)),
					slog.String("execution_id", string(candidate.ExecutionID)),
					slog.String("owner_instance", string(exec.InstanceID)))
				continue
			}
			if releaseErr := r.claims.ReleaseDispatchIntentFenced(cleanupCtx, candidate.ExecutionID, candidate.CapabilityID, candidate.AttemptID, owner, r.cfg.OwnerID, r.cfg.OwnerRevision); releaseErr != nil {
				r.cfg.Logger.Error("release outstanding dispatch claim",
					slog.String("execution_id", string(candidate.ExecutionID)),
					slog.String("error", releaseErr.Error()))
				if errors.Is(releaseErr, storage.ErrOwnerConflict) {
					return fmt.Errorf("release outstanding dispatch claim lost execution ownership: %w", releaseErr)
				}
				continue
			}
			removeOutstanding(candidate)
		}
		return nil
	}

	for _, intent := range intents {
		if intent == nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(err, releaseOutstanding(ctx, nil))
		}
		exec, err := r.executions.Get(ctx, intent.ExecutionID)
		if err != nil && errors.Is(err, storage.ErrOwnerConflict) {
			return fmt.Errorf("verify dispatch execution ownership: %w", err)
		}
		if err != nil || exec == nil {
			if err == nil {
				err = errors.New("execution lookup returned nil execution")
			}
			r.cfg.Logger.Warn("retain dispatch claim because ownership lookup failed",
				slog.String("execution_id", string(intent.ExecutionID)),
				slog.String("error", err.Error()))
			if ctx.Err() != nil {
				return errors.Join(ctx.Err(), releaseOutstanding(ctx, nil))
			}
			// A failed lookup cannot establish instance ownership. Keep the
			// claim leased; the final cleanup pass retries only after a fresh
			// detached lookup and releases it only if ownership is proven.
			continue
		}
		if exec.InstanceID != r.cfg.InstanceID {
			r.cfg.Logger.Error("foreign dispatch intent returned by claim",
				slog.String("instance", string(r.cfg.InstanceID)),
				slog.String("execution_id", string(intent.ExecutionID)),
				slog.String("owner_instance", string(exec.InstanceID)))
			return releaseOutstanding(ctx, intent)
		}
		if err := r.claims.ReleaseDispatchIntentFenced(ctx, intent.ExecutionID, intent.CapabilityID, intent.AttemptID, owner, r.cfg.OwnerID, r.cfg.OwnerRevision); err != nil {
			r.cfg.Logger.Error("release dispatch claim",
				slog.String("execution_id", string(intent.ExecutionID)),
				slog.String("capability_id", string(intent.CapabilityID)),
				slog.String("error", err.Error()))
			if errors.Is(err, storage.ErrOwnerConflict) {
				return fmt.Errorf("release dispatch claim lost execution ownership: %w", err)
			}
			continue
		}
		removeOutstanding(intent)
		if err := ctx.Err(); err != nil {
			return errors.Join(err, releaseOutstanding(ctx, nil))
		}
		ready := event.New(
			event.CapabilityReady,
			exec.ID,
			exec.CorrelationID,
			intent.CapabilityID,
			event.CapabilityReadyPayload{Params: exec.Params(intent.CapabilityID)},
		)
		if err := r.bus.Publish(ctx, ready); err != nil {
			if errors.Is(err, context.Canceled) && ctx.Err() != nil {
				return errors.Join(err, releaseOutstanding(ctx, nil))
			}
			r.cfg.Logger.Error("publish reconciled capability readiness",
				slog.String("execution_id", string(exec.ID)),
				slog.String("capability_id", string(intent.CapabilityID)),
				slog.String("error", err.Error()))
		}
	}
	if len(outstanding) > 0 {
		// A failed in-band release gets one final bounded retry. The claim
		// remains discoverable and is never published unless release succeeds.
		if err := releaseOutstanding(ctx, nil); err != nil {
			return fmt.Errorf("release outstanding dispatch claims lost execution ownership: %w", err)
		}
	}
	return nil
}
