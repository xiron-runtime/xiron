package instance

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/contracts"
	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	executionmodel "github.com/xiron-runtime/xiron/runtime/internal/execution"
	shared "github.com/xiron-runtime/xiron/shared/types/core"
)

// An execution must never be reported as running without something that could
// still finish it. That invariant has two failure points, and both are handled
// here:
//
//   - When an instance stops, the scheduler's Run loop observes the cancelled
//     instance context and returns, closing its subscriptions. The capability
//     runtime engine keeps running until its in-flight workers finish, but those
//     workers report a capability's outcome as an event on a bus that no longer
//     has a scheduler listening. Nothing else transitions an execution to a
//     terminal state, so it keeps an in-flight count above zero, never closes
//     its done channel, and persists as running.
//
//   - When an instance is restored after a restart it is metadata only: it has
//     no scheduler, no engine, and no bus. An execution that was running when
//     the previous process died could never advance again, yet it would still be
//     listed as running.
//
// Draining explicitly at both points keeps the terminal state a property of the
// execution rather than a side effect of which goroutine happens to win a
// shutdown race. Exactly one transition can take effect, because MarkCompleted
// and MarkFailed both refuse an execution that is already terminal.

// sweepPersistenceTimeout bounds persistence work that intentionally outlives
// the request or instance context it was triggered by (shutdown sweeps and
// restored metadata). It is a policy for that write, not a claim that the work
// can resume.
const sweepPersistenceTimeout = 10 * time.Second

// sweepUnresumableExecutions drives every execution of an instance to failed,
// persisting each one.
//
// It is used after a restart, where the instance has no scheduler, no engine and
// no bus. Nothing in this process can advance any of its executions, so reporting
// them as running would be a permanent lie rather than a temporary inaccuracy.
// Detached executions are included here for exactly that reason: without the
// runtime that owned them they cannot resume at all.
func sweepUnresumableExecutions(ctx context.Context, store contracts.ExecutionRepository, instanceID shared.ID, reason error) error {
	return sweepExecutions(ctx, store, instanceID, reason, "", 0, nil)
}

// sweepUnresumableExecutionsFenced is used by the current store owner when a
// non-durable history mode is restored. The failure snapshots are committed
// only while the same owner revision remains current.
func sweepUnresumableExecutionsFenced(ctx context.Context, store contracts.ExecutionRepository, instanceID shared.ID, reason error, ownerID string, revision uint64) error {
	if ownerID == "" || revision == 0 {
		return fmt.Errorf("restore sweep requires an owner fencing identity")
	}
	return sweepExecutions(ctx, store, instanceID, reason, ownerID, revision, nil)
}

// sweepAbandonedExecutions drives the executions an instance owned to failed
// after it stops, leaving detached executions alone.
//
// The distinction is the point. A detached task owns its own execution and is the
// only component that can still advance it: the engine finishes it during the
// drain if it can, and if the drain budget runs out nothing remains that could.
// Failing it here would replace a truthful "still running" with a false "failed"
// while the work it describes may well have completed moments later. It is left
// instead for the restore path, which records the accurate reason -- that the
// process ended with no runtime to resume it -- rather than a misleading one.
func sweepAbandonedExecutions(ctx context.Context, store contracts.ExecutionRepository, instanceID shared.ID, reason error) error {
	return sweepExecutions(ctx, store, instanceID, reason, "", 0, func(e *executionmodel.Execution) bool {
		return e.ParentExecutionID != ""
	})
}

// sweepAbandonedExecutionsFenced is the durable-mode shutdown path. Every
// terminal snapshot is committed under the store owner lease in the same
// transaction as its execution revision.
func sweepAbandonedExecutionsFenced(ctx context.Context, store contracts.ExecutionRepository, instanceID shared.ID, reason error, ownerID string, revision uint64) error {
	if ownerID == "" || revision == 0 {
		return fmt.Errorf("durable shutdown sweep requires an owner fencing identity")
	}
	return sweepExecutions(ctx, store, instanceID, reason, ownerID, revision, func(e *executionmodel.Execution) bool {
		return e.ParentExecutionID != ""
	})
}

// sweepExecutions persists every owned execution that skip does not exclude:
// unfinished ones are marked failed first, while terminal ones are re-saved
// idempotently so a final transition committed before the event writer stopped
// is not lost.
//
// The snapshot is written straight to the repository rather than published as an
// event. Both call sites run after the instance's event bus has stopped serving:
// the event persister has already returned, and it would save through the
// cancelled instance context in any case. There is also nothing left streaming to
// inform, so a publish would be discarded rather than observed.
func sweepExecutions(ctx context.Context, store contracts.ExecutionRepository, instanceID shared.ID, reason error, ownerID string, revision uint64, skip func(*executionmodel.Execution) bool) error {
	if store == nil {
		return nil
	}
	executions, err := store.ListByInstance(ctx, instanceID)
	if err != nil {
		return fmt.Errorf("list executions for instance %s: %w", instanceID, err)
	}

	var failures []error
	for _, exec := range executions {
		if skip != nil && skip(exec) {
			continue
		}
		if !exec.IsTerminal() {
			// A concurrent completion may win between IsTerminal and MarkFailed.
			// In that case the terminal state is still ours to persist: skipping
			// here would leave the durable snapshot stale after the event writer
			// has stopped. MarkFailed is idempotently rejected for terminal values.
			exec.MarkFailed(reason)
		}
		// Persist every execution we own, including ones already terminal in
		// memory. The event-driven snapshot writer serves the instance context;
		// when shutdown cancels it, a terminal transition committed just before
		// cancellation can remain only in memory. Skipping such an execution
		// leaves a stale running or pending durable record that a restart would
		// offer for cancellation or recovery. Saving here is idempotent and the
		// store's revision guard still rejects a genuinely newer snapshot.
		//
		// The instance context is already cancelled, so persistence cannot be
		// bounded by it. Callers pass a bounded background context for shutdown
		// sweeps; restore passes the live startup context.
		saveErr := retryPersistence(ctx, func() error {
			if revision != 0 {
				fenced, ok := store.(interface {
					SaveTransition(context.Context, *executionmodel.Execution, []*executionmodel.DispatchIntent, string, uint64) error
				})
				if !ok {
					return ErrExecutionPersistenceUnsupported
				}
				return fenced.SaveTransition(ctx, exec, nil, ownerID, revision)
			}
			return store.Save(ctx, exec)
		})
		if saveErr != nil {
			wrapped := fmt.Errorf("persist failed execution %s: %w", exec.ID, saveErr)
			if errors.Is(saveErr, storage.ErrOwnerConflict) {
				// The fencing epoch is invalid. No later execution in this sweep
				// may issue another durable mutation under the rejected owner.
				return errors.Join(append(failures, wrapped)...)
			}
			failures = append(failures, wrapped)
		}
	}
	return errors.Join(failures...)
}

// stoppedBeforeFinished explains that an execution lost its instance before it
// reached a terminal state. It is a failure rather than a cancellation because
// nothing asked the execution to stop; the instance went away underneath it.
func stoppedBeforeFinished(instanceID string) error {
	return fmt.Errorf("instance %s stopped before the execution finished", instanceID)
}

// restoredWithoutRuntime explains that an execution survived a process that
// ended without reaching a terminal state, and that no runtime exists that could
// finish it now.
func restoredWithoutRuntime(instanceID string) error {
	return fmt.Errorf("execution was interrupted by a restart of instance %s and has no runtime to resume it", instanceID)
}
