package instance

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/contracts"
	"github.com/xiron-runtime/xiron/runtime/internal/event"
	"github.com/xiron-runtime/xiron/runtime/internal/execution"
	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	"github.com/xiron-runtime/xiron/runtime/internal/storage/sqlite"
	"github.com/xiron-runtime/xiron/runtime/internal/types"
	shared "github.com/xiron-runtime/xiron/shared/types/core"
	"github.com/xiron-runtime/xiron/shared/types/protocol"
)

func newTestStore(t *testing.T) *sqlite.Store {
	t.Helper()
	store, err := sqlite.New(context.Background(), storage.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("open sqlite store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// blockingHelperMarker is the argument that tells a re-executed test binary to
// act as the drain test's helper program.
//
// The built-in passes the program and its arguments to the operating system
// separately, so the helper is selected by an argument rather than by an
// environment variable or by a program that happens to be installed.
const blockingHelperMarker = "xiron-drain-helper"

// TestBlockingHelperProcess is the program the drain test's capability runs.
//
// It is not a test in its own right. It only blocks when the test binary has
// been re-executed with blockingHelperMarker among its arguments, which is
// how the drain test produces a capability that stays in flight until its
// context dies without depending on a program being installed on the machine.
func TestBlockingHelperProcess(t *testing.T) {
	if !isBlockingHelperProcess() {
		t.Skip("helper process: only meaningful when re-executed by the drain test")
	}
	for _, arg := range os.Args {
		if arg == "complete" {
			os.Exit(0)
		}
	}
	time.Sleep(time.Minute)
	os.Exit(0)
}

// isBlockingHelperProcess reports whether this test binary was re-executed to
// act as the helper program.
func isBlockingHelperProcess() bool {
	for _, arg := range os.Args {
		if arg == blockingHelperMarker {
			return true
		}
	}
	return false
}

// blockingAssembly is the assembly behind startBlockingInstance: one
// capability whose implementation blocks until its context dies.
func blockingAssembly() shared.Assembly {
	return shared.Assembly{
		Metadata: shared.Metadata{ID: "sys_blocking", Name: "sys_blocking", Version: "1.0.0"},
		Specification: shared.AssemblySpec{
			Capabilities: []shared.Capability{{
				Metadata: shared.Metadata{ID: "cap_blocking", Name: "cap_blocking", Version: "1.0.0"},
				Type:     shared.CoreName("command"),
				Params: []shared.Port{
					{Name: "command", Type: shared.ValueString, Required: true},
					{Name: "args", Type: shared.ValueArray},
					{Name: "env", Type: shared.ValueObject},
				},
				Results: []shared.Port{
					{Name: "exit_code", Type: shared.ValueNumber},
					{Name: "stdout", Type: shared.ValueString},
					{Name: "stderr", Type: shared.ValueString},
					{Name: "success", Type: shared.ValueBool},
				},
			}},
		},
	}
}

// blockingParams runs the test binary again as the blocking helper.
func blockingParams() map[string]any {
	return map[string]any{
		"command": os.Args[0],
		"args":    []any{"-test.run=^TestBlockingHelperProcess$", blockingHelperMarker},
	}
}

// shortParams runs the test binary again as a helper that returns
// immediately, which produces an execution that completes on its own.
func shortParams() map[string]any {
	return map[string]any{
		"command": os.Args[0],
		"args":    []any{"-test.run=^TestBlockingHelperProcess$", blockingHelperMarker, "complete"},
	}
}

// startBlockingInstance brings up an instance whose single capability blocks on
// the in-process command runtime. A capability that blocks until its context
// dies is what makes an execution genuinely in flight, so stopping the
// instance exercises the window in which the scheduler can no longer report
// its outcome.
func startBlockingInstance(t *testing.T, store *sqlite.Store) *Instance {
	t.Helper()
	assembly := blockingAssembly()
	i, err := New(context.Background(), "inst_blocking", protocol.InstanceKey{
		AssemblyID: "sys_blocking", Version: "1.0.0",
	}, &assembly, 2, store)
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := i.Start(); err != nil {
		t.Fatalf("start instance: %v", err)
	}
	t.Cleanup(func() { _ = i.Stop() })
	return i
}

func startBlockingExecution(t *testing.T, i *Instance) *execution.Execution {
	t.Helper()
	exec, err := i.Execute(context.Background(), blockingParams())
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if exec.Status() == execution.StatusRunning && exec.InFlight() > 0 {
			return exec
		}
		if exec.IsTerminal() {
			t.Fatalf("execution reached %s before it was observed running (error %q)", exec.Status(), exec.Error())
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("execution never reported in flight (status %s, in flight %d)", exec.Status(), exec.InFlight())
	return nil
}

// An execution must not outlive its instance as "running". Once the instance
// context is cancelled the scheduler has already exited, so the drain in Stop is
// the only thing that can give a still-running execution a terminal state.
// A component failure must close execution admission and cancel sibling
// runtime loops. Stop remains the owner of the final drain and resource cleanup.
type ownerConflictSweepRepository struct {
	contracts.ExecutionRepository
	calls int
}

func (r *ownerConflictSweepRepository) SaveTransition(context.Context, *execution.Execution, []*execution.DispatchIntent, string, uint64) error {
	r.calls++
	return storage.ErrOwnerConflict
}

func TestSweepExecutionsStopsAfterOwnerConflict(t *testing.T) {
	store := newTestStore(t)
	repository := execution.NewExecutionStore(store)
	instanceID := shared.ID("inst_sweep_owner_conflict")
	blueprint := &types.ExecutionBlueprint{
		Metadata: shared.Metadata{ID: "sys_sweep_owner_conflict"},
		Nodes: map[shared.ID]types.ExecutionNode{
			"cap": {Capability: shared.Capability{Metadata: shared.Metadata{ID: "cap"}}},
		},
		EntryCapabilityIDs: []shared.ID{"cap"},
	}
	for i := 0; i < 2; i++ {
		exec, err := execution.NewExecution(blueprint, shared.NewID("request_"), instanceID, "", "", "", "")
		if err != nil {
			t.Fatalf("new execution: %v", err)
		}
		if err := repository.Add(context.Background(), exec); err != nil {
			t.Fatalf("add execution: %v", err)
		}
	}
	fenced := &ownerConflictSweepRepository{ExecutionRepository: repository}
	err := sweepExecutions(context.Background(), fenced, instanceID, errors.New("instance stopped"), "owner", 1, nil)
	if !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("sweepExecutions error = %v, want owner conflict", err)
	}
	if fenced.calls != 1 {
		t.Fatalf("attempted %d fenced writes after owner conflict, want exactly 1", fenced.calls)
	}
}

func TestRuntimeFailureClosesAdmissionAndCancelsInstance(t *testing.T) {
	store := newTestStore(t)
	i := startBlockingInstance(t, store)

	failure := errors.New("scheduler failed")
	i.fail(failure)

	if got := i.Status(); got != StatusFailed {
		t.Fatalf("instance status = %s, want %s", got, StatusFailed)
	}
	if !errors.Is(i.Failure(), failure) {
		t.Fatalf("instance failure = %v, want %v", i.Failure(), failure)
	}
	if err := i.ctx.Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("instance context error = %v, want context.Canceled", err)
	}
	if _, err := i.Execute(context.Background(), shortParams()); err == nil {
		t.Fatal("Execute() succeeded after runtime failure")
	}

	// Failure must drive the full Stop drain without waiting for an external
	// manager call, while preserving the failed terminal status for inspection.
	deadline := time.After(5 * time.Second)
	for {
		i.mu.RLock()
		done := i.stopDone
		i.mu.RUnlock()
		if done != nil {
			select {
			case <-done:
				if got := i.Status(); got != StatusFailed {
					t.Fatalf("final instance status = %s, want %s", got, StatusFailed)
				}
				return
			case <-deadline:
				t.Fatal("failed instance did not complete shutdown drain")
			}
		}
		select {
		case <-deadline:
			t.Fatal("failed instance did not start shutdown drain")
		case <-time.After(time.Millisecond):
		}
	}
}

func TestStopDrivesInFlightExecutionsToTerminal(t *testing.T) {
	store := newTestStore(t)
	i := startBlockingInstance(t, store)
	exec := startBlockingExecution(t, i)

	if err := i.Stop(); err != nil {
		t.Fatalf("stop instance: %v", err)
	}

	if got := exec.Status(); got != execution.StatusFailed {
		t.Fatalf("execution status = %s, want %s", got, execution.StatusFailed)
	}
	if got := exec.InFlight(); got != 0 {
		t.Fatalf("execution in flight = %d, want 0 on a terminal execution", got)
	}
	if exec.Error() == "" {
		t.Fatal("execution error is empty, want the reason it was abandoned")
	}

	// Wait observes the same terminal signal a consumer would, so it must not
	// block once the execution is terminal.
	waitCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := exec.Wait(waitCtx); err == nil {
		t.Fatal("Wait() = nil, want the terminal failure of an abandoned execution")
	}
}

// Repeated stops must not reopen or disturb an execution that is already
// terminal.
func TestStopIsIdempotentForExecutions(t *testing.T) {
	store := newTestStore(t)
	i := startBlockingInstance(t, store)
	exec := startBlockingExecution(t, i)

	for attempt := 0; attempt < 3; attempt++ {
		if err := i.Stop(); err != nil {
			t.Fatalf("stop instance (attempt %d): %v", attempt, err)
		}
	}
	if got := exec.Status(); got != execution.StatusFailed {
		t.Fatalf("execution status = %s, want %s", got, execution.StatusFailed)
	}
}

// The terminal state has to reach durable storage. A drained execution that is
// only terminal in memory is reported as running again after a restart, which is
// the user-visible half of the same bug.
func TestStopPersistsTerminalStateToStorage(t *testing.T) {
	store := newTestStore(t)
	i := startBlockingInstance(t, store)
	exec := startBlockingExecution(t, i)

	if err := i.Stop(); err != nil {
		t.Fatalf("stop instance: %v", err)
	}

	// Read through a fresh repository so the in-memory copy cannot answer.
	reloaded, err := execution.NewExecutionStore(store).Get(context.Background(), exec.ID)
	if err != nil {
		t.Fatalf("execution %s not found in storage after the instance stopped: %v", exec.ID, err)
	}
	if got := reloaded.Status(); got != execution.StatusFailed {
		t.Fatalf("persisted status = %s, want %s", got, execution.StatusFailed)
	}
	if got := reloaded.InFlight(); got != 0 {
		t.Fatalf("persisted in flight = %d, want 0", got)
	}
}

// A terminal in-memory state is not enough. The event-driven snapshot writer
// serves the instance context and can exit on cancellation before flushing a
// transition committed moments earlier. Stop is the last writer, so it must
// close that gap rather than skipping an execution that already looks terminal
// in memory.
//
// This fixes that state directly: the execution is persisted while pending and
// then marked failed only in memory. New builds the components but does not
// start the runtime goroutines, so no persister can flush the transition before
// Stop sweeps it. The dropped flush is therefore deterministic rather than a
// race against a background writer.
func TestStopPersistsTerminalStatesMarkedDuringShutdown(t *testing.T) {
	store := newTestStore(t)
	assembly := blockingAssembly()
	i, err := New(context.Background(), "inst_shutdown_flush", protocol.InstanceKey{
		AssemblyID: "sys_blocking", Version: "1.0.0",
	}, &assembly, 2, store)
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}

	exec, err := execution.NewExecution(i.Blueprint, shared.NewID("request_"), shared.ID(i.ID), i.Key.AssemblyID, i.Key.Version, i.Key.Hash, i.Key.Env)
	if err != nil {
		t.Fatalf("new execution: %v", err)
	}
	if err := i.store.Add(context.Background(), exec); err != nil {
		t.Fatalf("add execution: %v", err)
	}
	if !exec.MarkFailed(errors.New("failed while the instance was stopping")) {
		t.Fatalf("fixture: could not mark the pending execution failed (status %s)", exec.Status())
	}

	fresh := execution.NewExecutionStore(store)
	before, err := fresh.Get(context.Background(), exec.ID)
	if err != nil {
		t.Fatalf("read durable execution before stop: %v", err)
	}
	if before.IsTerminal() {
		t.Fatalf("fixture: durable execution is already %s; the dropped flush was not modelled", before.Status())
	}

	if err := i.Stop(); err != nil {
		t.Fatalf("stop instance: %v", err)
	}

	reloaded, err := fresh.Get(context.Background(), exec.ID)
	if err != nil {
		t.Fatalf("read durable execution after stop: %v", err)
	}
	if got := reloaded.Status(); got != execution.StatusFailed {
		t.Fatalf("persisted status = %s, want %s", got, execution.StatusFailed)
	}
	if got := reloaded.InFlight(); got != 0 {
		t.Fatalf("persisted in flight = %d, want 0", got)
	}
}

// An instance restored after a restart has no scheduler, engine or bus, so an
// execution persisted as running could never advance again. Restoring must not
// leave it looking live.
func TestRestoreInstanceDrainsExecutionsLeftRunning(t *testing.T) {
	store := newTestStore(t)
	instanceID := shared.ID("inst_interrupted")

	// Persist an execution that was mid-flight when the process died.
	exec, err := execution.NewExecution(&types.ExecutionBlueprint{
		Metadata: shared.Metadata{ID: "sys_interrupted"},
		Nodes: map[shared.ID]types.ExecutionNode{
			"cap_slow": {Capability: shared.Capability{Metadata: shared.Metadata{ID: "cap_slow"}}},
		},
		EntryCapabilityIDs: []shared.ID{"cap_slow"},
	}, shared.NewID("request_"), instanceID, "", "", "", "")
	if err != nil {
		t.Fatalf("new execution: %v", err)
	}
	if err := exec.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("start execution: %v", err)
	}
	if err := execution.NewExecutionStore(store).Add(context.Background(), exec); err != nil {
		t.Fatalf("add execution: %v", err)
	}

	restored, err := restoreInstance(
		context.Background(),
		metadata{ID: string(instanceID), Status: StatusRunning},
		execution.NewExecutionStore(store),
		event.NewStore(store),
		false,
		false,
		"",
		0,
	)
	if err != nil {
		t.Fatalf("restore instance: %v", err)
	}
	if restored.Status() != StatusFailed {
		t.Fatalf("restored instance status = %s, want %s", restored.Status(), StatusFailed)
	}

	reloaded, err := execution.NewExecutionStore(store).Get(context.Background(), exec.ID)
	if err != nil {
		t.Fatalf("execution %s not found after restore: %v", exec.ID, err)
	}
	if got := reloaded.Status(); got != execution.StatusFailed {
		t.Fatalf("restored execution status = %s, want %s", got, execution.StatusFailed)
	}
	if reloaded.Error() == "" {
		t.Fatal("restored execution error is empty, want the reason no runtime could resume it")
	}
}

// TestStopSweepsOnlyAfterRuntimeGoroutinesFinish pins the ordering the drain
// depends on.
//
// Stop used to sweep before awaiting the runtime goroutines, because once the
// instance context is cancelled the scheduler has exited and can no longer report
// an outcome. That reasoning is sound for the scheduler and wrong for the engine,
// which is still draining detached work and can still record a real completion
// for it. The sweep therefore claimed a failure for work that was in fact
// finishing successfully, and nothing could later correct the record.
//
// The instance's own wait group stands in for that drain, which makes the ordering
// observable without reproducing the whole detach path. The stand-in goroutine
// reports what the execution looked like *while it still held the wait group*: a
// correct Stop has not swept yet, so the execution is still unfinished.
func TestStopSweepsOnlyAfterRuntimeGoroutinesFinish(t *testing.T) {
	store := newTestStore(t)
	i := startBlockingInstance(t, store)
	exec := startBlockingExecution(t, i)

	sweptDuringDrain := make(chan bool, 1)
	drained := make(chan struct{})
	i.wg.Add(1)
	go func() {
		defer i.wg.Done()
		defer close(drained)
		// Released by the cancel inside Stop, so from here on Stop is inside the
		// window it is supposed to be draining.
		<-i.ctx.Done()
		time.Sleep(50 * time.Millisecond)
		sweptDuringDrain <- exec.IsTerminal()
		exec.MarkCompleted()
	}()

	if err := i.Stop(); err != nil {
		t.Fatalf("stop instance: %v", err)
	}

	select {
	case <-drained:
	default:
		t.Fatal("Stop returned before the drain finished")
	}

	if alreadyTerminal := <-sweptDuringDrain; alreadyTerminal {
		t.Errorf("the execution was already %s while the drain was still running: the sweep ran before the runtime goroutines finished, so a drain that was about to succeed was recorded as failed", exec.Status())
	}
	if got := exec.Status(); got != execution.StatusCompleted {
		t.Fatalf("execution status = %s, want %s: the drain's own outcome must be the one that survives", got, execution.StatusCompleted)
	}
}

// TestSweepLeavesDetachedExecutionsForRestore covers the other half of the same
// contract. A detached task owns its own execution and is the only thing that can
// advance it, so the sweep must not report a failure on its behalf. If the drain
// budget runs out, the accurate statement is that the process ended with no
// runtime to resume the work -- which is what the restore path reports.
func TestSweepLeavesDetachedExecutionsForRestore(t *testing.T) {
	store := newTestStore(t)
	executions := execution.NewExecutionStore(store)
	instanceID := shared.ID("inst_detached")

	blueprint := &types.ExecutionBlueprint{
		Metadata: shared.Metadata{ID: "sys_detached"},
		Nodes: map[shared.ID]types.ExecutionNode{
			"cap_slow": {Capability: shared.Capability{Metadata: shared.Metadata{ID: "cap_slow"}}},
		},
		EntryCapabilityIDs: []shared.ID{"cap_slow"},
	}

	// A detached task is its own execution, linked back to the parent that handed
	// the work off, and it is still running when the drain budget runs out.
	detached, err := execution.NewDetachedTask(blueprint, shared.NewID("request_"), instanceID, shared.NewID("exec_parent"))
	if err != nil {
		t.Fatalf("NewDetachedTask: %v", err)
	}
	if err := detached.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("start detached task: %v", err)
	}
	if err := executions.Add(context.Background(), detached); err != nil {
		t.Fatalf("add detached task: %v", err)
	}

	ordinary, err := execution.NewExecution(blueprint, shared.NewID("request_"), instanceID, "", "", "", "")
	if err != nil {
		t.Fatalf("new execution: %v", err)
	}
	if err := ordinary.Start(map[string]any{}, 1); err != nil {
		t.Fatalf("start execution: %v", err)
	}
	if err := executions.Add(context.Background(), ordinary); err != nil {
		t.Fatalf("add execution: %v", err)
	}

	sweepAbandonedExecutions(context.Background(), executions, instanceID, stoppedBeforeFinished(string(instanceID)))

	if !ordinary.IsTerminal() || ordinary.Status() != execution.StatusFailed {
		t.Errorf("ordinary execution status = %s, want %s: work the instance owns must still be given a terminal state", ordinary.Status(), execution.StatusFailed)
	}
	if detached.IsTerminal() {
		t.Errorf("the detached task was driven to %s; the sweep must leave it for the restore path, which can report accurately", detached.Status())
	}

	reloaded, err := executions.Get(context.Background(), detached.ID)
	if err != nil {
		t.Fatalf("detached task %s not found: %v", detached.ID, err)
	}
	if reloaded.IsTerminal() {
		t.Error("the detached task was persisted as terminal, so its truthful unfinished state would be lost on restart")
	}

	// A restart is what finally gives it a terminal state, and the reason it
	// records is the accurate one rather than "the instance stopped".
	restored, err := restoreInstance(
		context.Background(),
		metadata{ID: string(instanceID), Status: StatusRunning},
		execution.NewExecutionStore(store),
		event.NewStore(store),
		false,
		false,
		"",
		0,
	)
	if err != nil {
		t.Fatalf("restore instance: %v", err)
	}
	t.Cleanup(func() { _ = restored.Stop() })

	recovered, err := execution.NewExecutionStore(store).Get(context.Background(), detached.ID)
	if err != nil {
		t.Fatalf("detached task %s not found after restore: %v", detached.ID, err)
	}
	if !recovered.IsTerminal() {
		t.Fatalf("restored detached task status = %s, want a terminal state: nothing can resume it", recovered.Status())
	}
	if recovered.Error() == "" {
		t.Fatal("restored detached task error is empty, want the reason no runtime could resume it")
	}
}

// transientSaveRepository injects a single transient write failure into the
// execution repository while preserving the real backend for all other calls.
type transientSaveRepository struct {
	contracts.ExecutionRepository
	attempts int
}

func (r *transientSaveRepository) Save(ctx context.Context, exec *execution.Execution) error {
	r.attempts++
	if r.attempts == 1 {
		return errors.New("temporary storage outage")
	}
	return r.ExecutionRepository.Save(ctx, exec)
}

func TestShutdownSweepRetriesTransientExecutionWrite(t *testing.T) {
	store := newTestStore(t)
	assembly := blockingAssembly()
	i, err := New(context.Background(), "inst_sweep_retry", protocol.InstanceKey{
		AssemblyID: "sys_blocking", Version: "1.0.0",
	}, &assembly, 2, store)
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	exec, err := execution.NewExecution(i.Blueprint, shared.NewID("request_"), shared.ID(i.ID), i.Key.AssemblyID, i.Key.Version, i.Key.Hash, i.Key.Env)
	if err != nil {
		t.Fatalf("new execution: %v", err)
	}
	if err := execution.NewExecutionStore(store).Add(context.Background(), exec); err != nil {
		t.Fatalf("add execution: %v", err)
	}

	repository := &transientSaveRepository{ExecutionRepository: execution.NewExecutionStore(store)}
	if err := sweepUnresumableExecutions(context.Background(), repository, shared.ID(i.ID), errors.New("instance stopped")); err != nil {
		t.Fatalf("sweep after transient write failure: %v", err)
	}
	if repository.attempts != 2 {
		t.Fatalf("save attempts = %d, want 2 (one transient failure then success)", repository.attempts)
	}
	reloaded, err := execution.NewExecutionStore(store).Get(context.Background(), exec.ID)
	if err != nil {
		t.Fatalf("reload swept execution: %v", err)
	}
	if got := reloaded.Status(); got != execution.StatusFailed {
		t.Fatalf("persisted status = %s, want %s", got, execution.StatusFailed)
	}
}

// Concurrent Stop callers must share one shutdown operation. In particular,
// a second caller must not close the registry or bus while the first caller is
// still draining runtime goroutines.
func TestConcurrentStopWaitsForSingleShutdown(t *testing.T) {
	store := newTestStore(t)
	i := startBlockingInstance(t, store)

	drainStarted := make(chan struct{})
	releaseDrain := make(chan struct{})
	i.wg.Add(1)
	go func() {
		defer i.wg.Done()
		<-i.ctx.Done()
		close(drainStarted)
		<-releaseDrain
	}()

	firstDone := make(chan error, 1)
	go func() { firstDone <- i.Stop() }()
	select {
	case <-drainStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("first Stop did not enter the runtime drain")
	}

	secondDone := make(chan error, 1)
	go func() { secondDone <- i.Stop() }()
	select {
	case err := <-secondDone:
		t.Fatalf("second Stop returned before the shared drain completed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseDrain)
	for name, done := range map[string]<-chan error{"first": firstDone, "second": secondDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("%s Stop returned an error: %v", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s Stop did not finish", name)
		}
	}
	if got := i.Status(); got != StatusStopped {
		t.Fatalf("instance status = %s, want %s", got, StatusStopped)
	}
}

// A stopped instance owns a cancelled context and closed event bus. It cannot
// be restarted safely; callers must construct a fresh instance instead.
func TestStopWaitsForExecutionAdmissionToFinish(t *testing.T) {
	store := newTestStore(t)
	i := startBlockingInstance(t, store)

	// Model an admission holding the read side while its durable write and
	// start-event publication complete. Stop must not publish StatusStopping
	// or sweep until that critical section has finished.
	i.admissionMu.RLock()
	stopped := make(chan error, 1)
	go func() { stopped <- i.Stop() }()

	select {
	case err := <-stopped:
		t.Fatalf("Stop returned while execution admission was active: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	if got := i.Status(); got != StatusRunning {
		t.Fatalf("status during active admission = %s, want %s", got, StatusRunning)
	}
	i.admissionMu.RUnlock()

	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("stop instance: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Stop did not finish after admission released")
	}
	if got := i.Status(); got != StatusStopped {
		t.Fatalf("final status = %s, want %s", got, StatusStopped)
	}
}

func TestStartRejectsStoppedInstance(t *testing.T) {
	store := newTestStore(t)
	i := startBlockingInstance(t, store)
	if err := i.Stop(); err != nil {
		t.Fatalf("stop instance: %v", err)
	}
	if err := i.Start(); err == nil {
		t.Fatal("Start() succeeded after Stop(); the instance context and bus are already closed")
	}
	if got := i.Status(); got != StatusStopped {
		t.Fatalf("instance status = %s, want %s after rejected restart", got, StatusStopped)
	}
}


type ownerConflictShutdownRepository struct {
	contracts.ExecutionRepository
	calls int
}

func (r *ownerConflictShutdownRepository) SaveTransition(context.Context, *execution.Execution, []*execution.DispatchIntent, string, uint64) error {
	r.calls++
	return storage.ErrOwnerConflict
}

// Stop must publish a fencing conflict discovered by its final durable sweep
// to the manager. Otherwise sibling instances keep running until lease renewal.
func TestStopPublishesSweepOwnershipConflict(t *testing.T) {
	store := newTestStore(t)
	assembly := blockingAssembly()
	var notified error
	i, err := New(context.Background(), "inst_stop_owner_conflict", protocol.InstanceKey{
		AssemblyID: "sys_blocking", Version: "1.0.0",
	}, &assembly, 1, store,
		WithDurability(DurabilityDurable),
		WithOwnerConflictHandler(func(err error) { notified = err }),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	exec, err := execution.NewExecution(i.Blueprint, shared.NewID("request_"), shared.ID(i.ID), "", "", "", "")
	if err != nil {
		t.Fatalf("NewExecution: %v", err)
	}
	if err := i.store.Add(context.Background(), exec); err != nil {
		t.Fatalf("Add: %v", err)
	}
	fenced := &ownerConflictShutdownRepository{ExecutionRepository: i.store}
	i.store = fenced
	if err := i.Stop(); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("Stop error = %v, want owner conflict", err)
	}
	if fenced.calls != 1 {
		t.Fatalf("fenced writes = %d, want one", fenced.calls)
	}
	if !errors.Is(notified, storage.ErrOwnerConflict) {
		t.Fatalf("owner conflict notification = %v, want owner conflict", notified)
	}
	if got := i.Status(); got != StatusFailed {
		t.Fatalf("instance status = %s, want failed", got)
	}
	if !errors.Is(i.Failure(), storage.ErrOwnerConflict) {
		t.Fatalf("instance failure = %v, want owner conflict", i.Failure())
	}
}


func TestRuntimeFailurePublishesOwnershipConflictToManager(t *testing.T) {
	store := newTestStore(t)
	var notified error
	assembly := blockingAssembly()
	i, err := New(context.Background(), "inst_runtime_owner_conflict", protocol.InstanceKey{
		AssemblyID: "sys_blocking", Version: "1.0.0",
	}, &assembly, 1, store, WithOwnerConflictHandler(func(err error) { notified = err }))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	failure := fmt.Errorf("scheduler persistence: %w", storage.ErrOwnerConflict)
	i.Start()
	i.fail(failure)
	if !errors.Is(notified, storage.ErrOwnerConflict) {
		t.Fatalf("manager notification = %v, want owner conflict", notified)
	}
	if !errors.Is(i.Failure(), storage.ErrOwnerConflict) {
		t.Fatalf("instance failure = %v, want owner conflict", i.Failure())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := i.WaitStopped(ctx); err != nil {
		t.Fatalf("wait for shutdown: %v", err)
	}
}
