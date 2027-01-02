package instance

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/assembly"
	"github.com/xiron-runtime/xiron/runtime/internal/execution"
	"github.com/xiron-runtime/xiron/runtime/internal/runtimeconfig"
	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	"github.com/xiron-runtime/xiron/shared/types/protocol"
)

func TestNonOwnerManagerStartsReadOnly(t *testing.T) {
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_read_only", Version: "1.0.0", Hash: "read_only_hash"}
	registerRecoveryAssembly(t, store, key, "cap_read_only")
	persistRecoveryMetadata(t, store, "inst_read_only", key)

	ownerCtx, cancelOwner := context.WithCancel(context.Background())
	defer cancelOwner()
	owner, err := NewManager(ownerCtx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create owner manager: %v", err)
	}
	ownerLease := owner.ownerLeaseSnapshot()
	if ownerLease == nil || ownerLease.Revision == 0 {
		t.Fatal("first manager did not acquire the store owner lease")
	}

	frontendCtx, cancelFrontend := context.WithCancel(context.Background())
	defer cancelFrontend()
	frontend, err := NewManager(frontendCtx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create non-owner frontend: %v", err)
	}
	if frontendLease := frontend.ownerLeaseSnapshot(); frontendLease != nil && frontendLease.Revision != 0 {
		t.Fatal("second manager unexpectedly acquired the live owner lease")
	}
	if _, ok := frontend.GetByID("inst_read_only"); !ok {
		t.Fatal("non-owner frontend did not restore instance metadata for reads")
	}
	if _, _, err := frontend.GetOrCreate(frontendCtx, key); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("non-owner GetOrCreate error = %v, want owner conflict", err)
	}
}

func TestNonOwnerHistoryManagerDoesNotSweepExecutions(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_read_only_history", Version: "1.0.0", Hash: "read_only_history_hash"}
	registerRecoveryAssembly(t, store, key, "cap_read_only_history")
	persistRecoveryMetadata(t, store, "inst_read_only_history", key)
	exec := persistRecoveryExecution(t, store, "inst_read_only_history", key, "cap_read_only_history", true, map[string]any{"value": "preserve"})

	if _, err := store.AcquireOwnerLease(ctx, "live-project-owner", storage.OwnerRoleProject); err != nil {
		t.Fatalf("acquire live owner lease: %v", err)
	}

	frontend, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityHistory))
	if err != nil {
		t.Fatalf("create non-owner history frontend: %v", err)
	}
	if _, ok := frontend.GetByID("inst_read_only_history"); !ok {
		t.Fatal("non-owner frontend did not restore instance metadata")
	}
	reloaded, err := execution.NewExecutionStore(store).Get(ctx, exec.ID)
	if err != nil {
		t.Fatalf("reload execution: %v", err)
	}
	if reloaded.Status() != execution.StatusRunning {
		t.Fatalf("non-owner history frontend changed execution status to %s; want %s", reloaded.Status(), execution.StatusRunning)
	}
	restored, ok := frontend.GetByID("inst_read_only_history")
	if !ok {
		t.Fatal("restored read-only instance disappeared")
	}
	if _, err := restored.Execute(ctx, map[string]any{"value": "must-not-run"}); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("non-owner Execute error = %v, want owner conflict", err)
	}
	if err := restored.CancelExecution(ctx, exec.ID, errors.New("must-not-cancel")); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("non-owner CancelExecution error = %v, want owner conflict", err)
	}
	if err := restored.Stop(); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("non-owner Stop error = %v, want owner conflict", err)
	}
	if _, err := restored.DeliverSignal(ctx, SignalDeliveryRequest{ExecutionID: exec.ID, DeliveryID: "d1", SignalName: "approve"}); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("non-owner DeliverSignal error = %v, want owner conflict", err)
	}
}

func TestRuntimeFailurePersistsManagerMetadata(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_failure_metadata", Version: "1.0.0", Hash: "failure_metadata_hash"}
	registerRecoveryAssembly(t, store, key, "cap_failure_metadata")

	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityHistory))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	inst, created, err := manager.GetOrCreate(ctx, key)
	if err != nil {
		t.Fatalf("GetOrCreate: %v", err)
	}
	if !created {
		t.Fatal("expected a newly created instance")
	}

	cause := errors.New("injected scheduler failure")
	inst.fail(cause)
	waitFor(t, 5*time.Second, func() bool {
		rec, loadErr := manager.metadata.Get(ctx, inst.ID)
		return loadErr == nil && rec.Status == StatusFailed
	}, "runtime failure was not persisted to instance metadata")

	rec, err := manager.metadata.Get(ctx, inst.ID)
	if err != nil {
		t.Fatalf("reload failed instance metadata: %v", err)
	}
	if rec.Status != StatusFailed {
		t.Fatalf("persisted status = %s, want %s", rec.Status, StatusFailed)
	}

	// A subsequent manager must preserve the terminal failed state rather than
	// treating the instance as an interrupted running runtime.
	next, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityHistory))
	if err != nil {
		t.Fatalf("restore manager: %v", err)
	}
	restored, ok := next.GetByID(inst.ID)
	if !ok {
		t.Fatal("failed instance metadata was not restored")
	}
	if restored.Status() != StatusFailed {
		t.Fatalf("restored status = %s, want %s", restored.Status(), StatusFailed)
	}
}

func TestWithExecutorsInvalidPayloadReturnsError(t *testing.T) {
	_, err := withExecutors(assembly.RegisteredAssembly{
		Key:                     protocol.InstanceKey{AssemblyID: "sys_test"},
		ExecutionConfigurations: make(chan int),
	})
	if err == nil {
		t.Fatal("withExecutors() error = nil, want decode failure")
	}
}

func TestWithExecutorsValidPayloadReturnsOption(t *testing.T) {
	opt, err := withExecutors(assembly.RegisteredAssembly{
		Key: protocol.InstanceKey{AssemblyID: "sys_test"},
		ExecutionConfigurations: map[string]any{
			"resolved_executors": []any{},
		},
	})
	if err != nil {
		t.Fatalf("withExecutors() error = %v", err)
	}
	if opt == nil {
		t.Fatal("withExecutors() option = nil, want non-nil Option")
	}
}

func TestRemoveRefusesUnfinishedExecutionsWithoutForce(t *testing.T) {
	store := newTestStore(t)
	inst := startBlockingInstance(t, store)
	startBlockingExecution(t, inst)

	manager, err := NewManager(context.Background(), 1, 0, store, assembly.NewRepository(store))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	manager.instancesByID[inst.ID] = inst
	manager.instancesByKey[inst.Key] = inst

	_, err = manager.Remove(context.Background(), inst.ID, false)
	if !errors.Is(err, ErrActiveExecutions) {
		t.Fatalf("Remove() error = %v, want ErrActiveExecutions", err)
	}
	if inst.Status() == StatusStopped {
		t.Fatal("refused removal still stopped the instance")
	}

	removed, err := manager.Remove(context.Background(), inst.ID, true)
	if err != nil {
		t.Fatalf("forced Remove(): %v", err)
	}
	if !removed {
		t.Fatal("forced Remove() did not remove the instance")
	}
}

// TestManagerPassesExecutionPolicyToCreatedInstance proves the manager carries
// the resolved deployment policy into every instance it constructs.
func TestManagerPassesExecutionPolicyToCreatedInstance(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_policy_manager", Version: "1.0.0", Hash: "policy_manager_hash"}
	registerRecoveryAssembly(t, store, key, "cap")
	policy := runtimeconfig.ExecutionPolicy{
		WaitDeadlinePolicy: "continue",
		MaxLifetime:        2 * time.Hour,
		TimerPollInterval:  25 * time.Millisecond,
		TimerPollBatchSize: 7,
	}

	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store),
		WithDurability(DurabilityNone), WithExecutionPolicy(policy))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	inst, created, err := manager.GetOrCreate(ctx, key)
	if err != nil {
		t.Fatalf("GetOrCreate: %v", err)
	}
	if !created || inst == nil {
		t.Fatalf("GetOrCreate returned created=%v instance=%v", created, inst)
	}
	defer func() { _ = inst.Stop() }()

	if inst.executionPolicy != policy {
		t.Fatalf("instance policy = %+v, want %+v", inst.executionPolicy, policy)
	}

	exec, err := inst.Execute(ctx, map[string]any{"value": "manager-none-mode"})
	if err != nil {
		t.Fatalf("execute through none-mode manager instance: %v", err)
	}
	waitFor(t, 10*time.Second, exec.IsTerminal, "none-mode manager execution did not finish")
	if exec.Status() != execution.StatusCompleted {
		t.Fatalf("none-mode manager execution status = %s, want completed: %s", exec.Status(), exec.Error())
	}
	if _, err := store.Get(ctx, "executions/"+string(exec.ID)); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("none-mode manager persisted execution snapshot: %v", err)
	}
}

func TestManagerCloseReleasesOwnerLease(t *testing.T) {
	store := newTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	key := protocol.InstanceKey{AssemblyID: "sys_manager_close_drains", Version: "1.0.0", Hash: "manager_close_drains_hash"}
	registerRecoveryAssembly(t, store, key, "cap_manager_close_drains")
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create owner manager: %v", err)
	}
	lease := manager.ownerLeaseSnapshot()
	if lease == nil || lease.Revision == 0 {
		t.Fatal("manager did not acquire owner lease")
	}
	inst, created, err := manager.GetOrCreate(ctx, key)
	if err != nil {
		t.Fatalf("create runtime before manager close: %v", err)
	}
	if !created || inst.Status() != StatusRunning {
		t.Fatalf("instance created=%v status=%s, want running", created, inst.Status())
	}

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer closeCancel()
	if err := manager.Close(closeCtx); err != nil {
		t.Fatalf("close manager: %v", err)
	}
	if status := inst.Status(); status != StatusStopped {
		t.Fatalf("instance status after manager close = %s, want stopped", status)
	}

	next, err := store.AcquireOwnerLease(context.Background(), "next-project-owner", storage.OwnerRoleProject)
	if err != nil {
		t.Fatalf("acquire lease after graceful close: %v", err)
	}
	if next.Revision <= lease.Revision {
		t.Fatalf("successor lease revision = %d, want > %d", next.Revision, lease.Revision)
	}
}

func TestManagerCloseHonorsContextWhileWaitingForMutation(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	// Hold the gate as if a manager mutation is still in progress. Close must
	// honor its deadline instead of waiting indefinitely for that operation.
	<-manager.mutationGate
	closeCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := manager.Close(closeCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close while mutation is active = %v, want context deadline", err)
	}
	manager.mutationGate <- struct{}{}
	if err := manager.Close(ctx); err != nil {
		t.Fatalf("Close after mutation gate is released: %v", err)
	}
}

func TestManagerMutationGateRejectsOperationsAfterClose(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	if err := manager.Close(ctx); err != nil {
		t.Fatalf("close manager: %v", err)
	}
	if err := manager.Stop(ctx, "missing"); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("Stop after close = %v, want ErrManagerClosed", err)
	}
	if err := manager.Clear(ctx, true); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("Clear after close = %v, want ErrManagerClosed", err)
	}
	if _, err := manager.RemoveByAssembly(ctx, protocol.InstanceKey{AssemblyID: "sys_missing"}, true); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("RemoveByAssembly after close = %v, want ErrManagerClosed", err)
	}
	if _, err := manager.Remove(ctx, "inst_missing", true); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("Remove after close = %v, want ErrManagerClosed", err)
	}
}

func TestManagerCloseRetainsLeaseWhenRuntimeCannotStop(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_manager_close_blocked", Version: "1.0.0", Hash: "manager_close_blocked_hash"}
	registerRecoveryAssembly(t, store, key, "cap_manager_close_blocked")

	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	inst, created, err := manager.GetOrCreate(ctx, key)
	if err != nil {
		t.Fatalf("GetOrCreate: %v", err)
	}
	if !created || inst.Status() != StatusRunning {
		t.Fatalf("instance created=%v status=%s, want running", created, inst.Status())
	}
	lease := manager.ownerLeaseSnapshot()
	if lease == nil || lease.Revision == 0 {
		t.Fatal("manager has no owner lease")
	}

	// A runtime that cannot be stopped must prevent lease transfer at close.
	inst.readOnly = true
	closeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := manager.Close(closeCtx); err == nil {
		t.Fatal("manager.Close succeeded while runtime remained active")
	}
	if _, _, err := manager.GetOrCreate(ctx, key); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("GetOrCreate during retryable shutdown = %v, want ErrManagerClosed", err)
	}
	if inst.Status() != StatusRunning {
		t.Fatalf("instance status after failed close = %s, want running", inst.Status())
	}
	if got := manager.ownerLeaseSnapshot(); got == nil || got.Revision != lease.Revision {
		t.Fatalf("owner lease after failed close = %+v, want retained revision %d", got, lease.Revision)
	}
	if _, err := store.AcquireOwnerLease(ctx, "manager-close-blocked-successor", storage.OwnerRoleProject); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("successor lease acquisition error = %v, want owner conflict", err)
	}

	// A failed close is retryable after the runtime becomes stoppable.
	inst.readOnly = false
	if err := manager.Close(closeCtx); err != nil {
		t.Fatalf("retry manager.Close after runtime repair: %v", err)
	}
	if status := inst.Status(); status != StatusStopped {
		t.Fatalf("instance status after successful retry = %s, want stopped", status)
	}
	if _, _, err := manager.GetOrCreate(ctx, key); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("GetOrCreate after successful close = %v, want ErrManagerClosed", err)
	}
	if got := manager.ownerLeaseSnapshot(); got != nil {
		t.Fatalf("owner lease after successful retry = %+v, want released", got)
	}
	if _, err := store.AcquireOwnerLease(ctx, "manager-close-retry-successor", storage.OwnerRoleProject); err != nil {
		t.Fatalf("successor could not acquire lease after retry: %v", err)
	}
}

func TestManagerFailsLiveInstancesAfterOwnershipLoss(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_owner_loss_shutdown", Version: "1.0.0", Hash: "owner_loss_shutdown_hash"}
	registerRecoveryAssembly(t, store, key, "cap_owner_loss_shutdown")

	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create owner manager: %v", err)
	}
	inst, created, err := manager.GetOrCreate(ctx, key)
	if err != nil {
		t.Fatalf("GetOrCreate: %v", err)
	}
	if !created || inst.Status() != StatusRunning {
		t.Fatalf("instance created=%v status=%s, want running instance", created, inst.Status())
	}

	lease := manager.ownerLeaseSnapshot()
	if lease == nil || lease.Revision == 0 {
		t.Fatal("manager has no owner lease")
	}
	if err := storage.ReleaseOwnerLease(store, ctx, manager.ownerID, lease.Revision); err != nil {
		t.Fatalf("release original owner lease: %v", err)
	}
	if _, err := store.AcquireOwnerLease(ctx, "replacement-owner", storage.OwnerRoleProject); err != nil {
		t.Fatalf("acquire replacement owner lease: %v", err)
	}
	// Simulate a durable metadata transaction discovering that the cached
	// lease has already been superseded, before the next heartbeat runs.
	if err := manager.saveMetadata(ctx, recordFor(inst, StatusRunning)); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("saveMetadata after lease transfer = %v, want owner conflict", err)
	}

	waitFor(t, 5*time.Second, func() bool { return inst.Status() == StatusFailed }, "live instance was not failed after ownership loss")
	if _, err := inst.Execute(ctx, map[string]any{"value": "must-not-run"}); err == nil {
		t.Fatal("instance accepted execution after ownership loss")
	}
}

func TestOwnerFencePublishesLocallyDetectedOwnershipLoss(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_owner_fence_local_loss", Version: "1.0.0", Hash: "owner_fence_local_loss_hash"}
	registerRecoveryAssembly(t, store, key, "cap_owner_fence_local_loss")

	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := manager.Close(closeCtx); err != nil {
			t.Errorf("close manager: %v", err)
		}
	})
	inst, created, err := manager.GetOrCreate(ctx, key)
	if err != nil || !created {
		t.Fatalf("GetOrCreate created=%v err=%v", created, err)
	}

	// Simulate a locally detected stale cache without notifying the manager
	// through setOwnerLease; ownerFence itself must publish the transition.
	lease := manager.ownerLeaseSnapshot()
	if lease == nil || lease.Revision == 0 {
		t.Fatal("manager has no owner lease")
	}
	lease.OwnerID = "replacement-owner"
	manager.ownerLeaseMu.Lock()
	manager.ownerLease = lease
	manager.ownerLeaseMu.Unlock()

	if _, _, err := manager.ownerFence(); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("ownerFence with foreign cached owner = %v, want owner conflict", err)
	}
	if got := manager.ownerLeaseSnapshot(); got != nil {
		t.Fatalf("owner lease cache was not cleared after local conflict: %+v", got)
	}
	waitFor(t, 5*time.Second, func() bool { return inst.Status() == StatusFailed },
		"live instance was not failed after ownerFence detected local ownership loss")
	if _, err := inst.Execute(ctx, map[string]any{"value": "must-not-run"}); err == nil {
		t.Fatal("instance accepted execution after local ownership loss")
	}
}

func TestInstanceAdmissionFailsRuntimeOnOwnershipConflict(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_admission_owner_loss", Version: "1.0.0", Hash: "admission_owner_loss_hash"}
	registerRecoveryAssembly(t, store, key, "cap_admission_owner_loss")
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := manager.Close(closeCtx); err != nil {
			t.Errorf("close manager: %v", err)
		}
	})
	inst, created, err := manager.GetOrCreate(ctx, key)
	if err != nil || !created {
		t.Fatalf("GetOrCreate created=%v err=%v", created, err)
	}
	lease := manager.ownerLeaseSnapshot()
	if lease == nil || lease.Revision == 0 {
		t.Fatal("manager has no owner lease")
	}
	if err := storage.ReleaseOwnerLease(store, ctx, manager.ownerID, lease.Revision); err != nil {
		t.Fatalf("release owner lease: %v", err)
	}
	if _, err := store.AcquireOwnerLease(ctx, "replacement-admission-owner", storage.OwnerRoleProject); err != nil {
		t.Fatalf("acquire replacement lease: %v", err)
	}
	executeResult := make(chan error, 1)
	go func() {
		_, executeErr := inst.Execute(ctx, map[string]any{"value": "must-not-run"})
		executeResult <- executeErr
	}()
	select {
	case err := <-executeResult:
		if !errors.Is(err, storage.ErrOwnerConflict) {
			t.Fatalf("Execute after ownership transfer = %v, want owner conflict", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Execute deadlocked while failing the instance after fenced admission conflict")
	}
	waitFor(t, 5*time.Second, func() bool { return inst.Status() == StatusFailed }, "instance remained live after fenced admission conflict")
}

func TestExecutionStartPublishFailureFailsAndDrainsInstance(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_start_publish_failure", Version: "1.0.0", Hash: "start_publish_failure_hash"}
	registerRecoveryAssembly(t, store, key, "cap_start_publish_failure")
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := manager.Close(closeCtx); err != nil {
			t.Errorf("close manager: %v", err)
		}
	})
	inst, created, err := manager.GetOrCreate(ctx, key)
	if err != nil || !created {
		t.Fatalf("GetOrCreate created=%v err=%v", created, err)
	}

	// Force the post-admission event publication to fail. The execution record
	// has already been committed at this point and must not remain pending.
	inst.Bus().Close()
	if _, err := inst.Execute(ctx, map[string]any{"value": "persisted-before-publish"}); err == nil {
		t.Fatal("Execute() error = nil, want closed event bus failure")
	}
	waitFor(t, 5*time.Second, func() bool { return inst.Status() == StatusFailed }, "instance remained live after start-event publication failure")
	// StatusFailed is published when shutdown begins. Join Stop so the durable
	// execution sweep has completed before inspecting the final stored snapshot.
	if err := inst.Stop(); err != nil {
		t.Fatalf("wait for failed instance drain: %v", err)
	}

	executions, err := inst.ListExecutions(ctx)
	if err != nil {
		t.Fatalf("list admitted execution: %v", err)
	}
	if len(executions) != 1 {
		t.Fatalf("persisted executions = %d, want exactly one admitted execution", len(executions))
	}
	if !executions[0].IsTerminal() {
		t.Fatalf("admitted execution status = %s, want terminal status after failed publication", executions[0].Status())
	}
}

func TestManagerOwnerStateChangeHandlerTracksRelease(t *testing.T) {
	store := newTestStore(t)
	changes := make(chan bool, 2)
	manager, err := NewManager(context.Background(), 1, 0, store, assembly.NewRepository(store),
		WithOwnerStateChangeHandler(func(owner bool) { changes <- owner }))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	if !manager.IsExecutionOwner() {
		t.Fatal("new manager did not acquire ownership")
	}
	select {
	case owner := <-changes:
		if !owner {
			t.Fatal("initial ownership callback reported false")
		}
	default:
		t.Fatal("initial ownership transition was not reported")
	}
	if err := manager.Close(context.Background()); err != nil {
		t.Fatalf("close manager: %v", err)
	}
	select {
	case owner := <-changes:
		if owner {
			t.Fatal("release callback reported continued ownership")
		}
	default:
		t.Fatal("lease release did not publish ownership loss")
	}
}

func TestManagerHeartbeatRenewsLeaseWithoutChangingFencingRevision(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store),
		WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create durable manager: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := manager.Close(closeCtx); err != nil {
			t.Errorf("close manager: %v", err)
		}
	})

	before := manager.ownerLeaseSnapshot()
	if before == nil || before.Revision == 0 {
		t.Fatal("manager did not acquire an owner lease")
	}
	if !manager.renewOwnerLease(ctx) {
		t.Fatal("heartbeat reported ownership loss for the current owner")
	}
	after := manager.ownerLeaseSnapshot()
	if after == nil {
		t.Fatal("manager discarded the lease after a successful heartbeat")
	}
	if after.Revision != before.Revision {
		t.Fatalf("heartbeat changed fencing revision from %d to %d", before.Revision, after.Revision)
	}
	if !after.LeaseExpiresAt.After(before.LeaseExpiresAt) {
		t.Fatalf("heartbeat expiry = %s, want later than %s", after.LeaseExpiresAt, before.LeaseExpiresAt)
	}
}

func TestManagerHeartbeatMakesPreemptedDaemonReadOnly(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	changes := make(chan bool, 2)
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store),
		WithDurability(DurabilityDurable),
		WithOwnerRole(storage.OwnerRoleDaemon),
		WithOwnerStateChangeHandler(func(owner bool) { changes <- owner }))
	if err != nil {
		t.Fatalf("create daemon manager: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := manager.Close(closeCtx); err != nil {
			t.Errorf("close manager: %v", err)
		}
	})

	daemonLease := manager.ownerLeaseSnapshot()
	if daemonLease == nil || daemonLease.Revision == 0 {
		t.Fatal("daemon manager did not acquire its frontend lease")
	}
	select {
	case owner := <-changes:
		if !owner {
			t.Fatal("initial daemon ownership callback reported false")
		}
	default:
		t.Fatal("initial daemon ownership transition was not reported")
	}

	projectLease, err := store.AcquireOwnerLease(ctx, "higher-preference-project", storage.OwnerRoleProject)
	if err != nil {
		t.Fatalf("project preemption: %v", err)
	}
	if projectLease.Revision <= daemonLease.Revision {
		t.Fatalf("project fencing revision = %d, want greater than daemon revision %d", projectLease.Revision, daemonLease.Revision)
	}

	if manager.renewOwnerLease(ctx) {
		t.Fatal("preempted daemon heartbeat reported continued ownership")
	}
	if got := manager.ownerLeaseSnapshot(); got != nil {
		t.Fatalf("preempted manager retained owner lease: %+v", got)
	}
	if err := manager.enforceOwner(); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("preempted manager enforceOwner() = %v, want owner conflict", err)
	}
	select {
	case owner := <-changes:
		if owner {
			t.Fatal("ownership-loss callback reported that the daemon remained owner")
		}
	default:
		t.Fatal("ownership loss was not published to the manager callback")
	}
}

func TestFailureCallbackDoesNotRecreateRemovedInstanceMetadata(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_removed_failure", Version: "1.0.0", Hash: "removed_failure_hash"}
	registerRecoveryAssembly(t, store, key, "cap_removed_failure")
	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityHistory))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	inst, created, err := manager.GetOrCreate(ctx, key)
	if err != nil {
		t.Fatalf("GetOrCreate: %v", err)
	}
	if !created {
		t.Fatal("expected a newly created instance")
	}
	defer func() { _ = inst.Stop() }()

	// Model the removal window: the instance has reached its failed terminal
	// state, but its manager entry has already been detached.
	inst.mu.Lock()
	inst.status = StatusFailed
	inst.mu.Unlock()
	manager.mu.Lock()
	delete(manager.instancesByID, inst.ID)
	delete(manager.instancesByKey, inst.Key)
	manager.mu.Unlock()

	if err := manager.persistFailedInstance(inst); err != nil {
		t.Fatalf("persist failure callback for removed instance: %v", err)
	}
	rec, err := manager.metadata.Get(ctx, inst.ID)
	if err != nil {
		t.Fatalf("reload metadata: %v", err)
	}
	if rec.Status != StatusRunning {
		t.Fatalf("removed instance metadata status = %s, want unchanged running state", rec.Status)
	}
}

func TestFailedStartupCleanupRetainsLeaseWhenRuntimeCannotStop(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_startup_cleanup_blocked", Version: "1.0.0", Hash: "startup_cleanup_blocked_hash"}
	registerRecoveryAssembly(t, store, key, "cap_startup_cleanup_blocked")

	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	inst, created, err := manager.GetOrCreate(ctx, key)
	if err != nil {
		t.Fatalf("GetOrCreate: %v", err)
	}
	if !created || inst.Status() != StatusRunning {
		t.Fatalf("instance created=%v status=%s, want running", created, inst.Status())
	}
	lease := manager.ownerLeaseSnapshot()
	if lease == nil || lease.Revision == 0 {
		t.Fatal("manager did not acquire owner lease")
	}

	// Model a runtime that has become read-only after startup. Stop must refuse
	// to mutate it, so failed-startup cleanup must not release its owner lease.
	inst.readOnly = true
	if err := manager.cleanupFailedStartup(); err == nil {
		t.Fatal("cleanupFailedStartup succeeded while runtime remained active")
	}
	if inst.Status() != StatusRunning {
		t.Fatalf("instance status after refused stop = %s, want running", inst.Status())
	}
	if got := manager.ownerLeaseSnapshot(); got == nil || got.Revision != lease.Revision {
		t.Fatalf("owner lease after refused stop = %+v, want retained revision %d", got, lease.Revision)
	}
	if _, err := store.AcquireOwnerLease(ctx, "startup-cleanup-blocked-successor", storage.OwnerRoleProject); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("successor lease acquisition error = %v, want owner conflict", err)
	}
}

func TestFailedStartupCleanupStopsRecoveredInstancesAndReleasesLease(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_startup_cleanup", Version: "1.0.0", Hash: "startup_cleanup_hash"}
	registerRecoveryAssembly(t, store, key, "cap_startup_cleanup")

	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	inst, created, err := manager.GetOrCreate(ctx, key)
	if err != nil {
		t.Fatalf("GetOrCreate: %v", err)
	}
	if !created || inst.Status() != StatusRunning {
		t.Fatalf("instance created=%v status=%s, want running", created, inst.Status())
	}
	lease := manager.ownerLeaseSnapshot()
	if lease == nil || lease.Revision == 0 {
		t.Fatal("manager did not acquire owner lease")
	}

	if err := manager.cleanupFailedStartup(); err != nil {
		t.Fatalf("cleanupFailedStartup: %v", err)
	}
	if inst.Status() != StatusStopped {
		t.Fatalf("recovered instance status after cleanup = %s, want stopped", inst.Status())
	}
	if got := manager.ownerLeaseSnapshot(); got != nil {
		t.Fatalf("owner lease after failed startup cleanup = %+v, want nil", got)
	}
	next, err := store.AcquireOwnerLease(ctx, "startup-cleanup-successor", storage.OwnerRoleProject)
	if err != nil {
		t.Fatalf("acquire lease after startup cleanup: %v", err)
	}
	if next.Revision <= lease.Revision {
		t.Fatalf("successor revision = %d, want greater than %d", next.Revision, lease.Revision)
	}
}


func TestEnforceOwnerPublishesLocallyDetectedOwnershipLoss(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	key := protocol.InstanceKey{AssemblyID: "sys_enforce_owner_local_loss", Version: "1.0.0", Hash: "enforce_owner_local_loss_hash"}
	registerRecoveryAssembly(t, store, key, "cap_enforce_owner_local_loss")

	manager, err := NewManager(ctx, 1, 0, store, assembly.NewRepository(store), WithDurability(DurabilityDurable))
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := manager.Close(closeCtx); err != nil {
			t.Errorf("close manager: %v", err)
		}
	})
	inst, created, err := manager.GetOrCreate(ctx, key)
	if err != nil || !created {
		t.Fatalf("GetOrCreate created=%v err=%v", created, err)
	}

	lease := manager.ownerLeaseSnapshot()
	if lease == nil || lease.Revision == 0 {
		t.Fatal("manager has no owner lease")
	}
	lease.OwnerID = "replacement-owner"
	manager.ownerLeaseMu.Lock()
	manager.ownerLease = lease
	manager.ownerLeaseMu.Unlock()

	if err := manager.enforceOwner(); !errors.Is(err, storage.ErrOwnerConflict) {
		t.Fatalf("enforceOwner with foreign cached owner = %v, want owner conflict", err)
	}
	if got := manager.ownerLeaseSnapshot(); got != nil {
		t.Fatalf("owner lease cache was not cleared after local conflict: %+v", got)
	}
	waitFor(t, 5*time.Second, func() bool { return inst.Status() == StatusFailed },
		"live instance was not failed after enforceOwner detected local ownership loss")
	if _, err := inst.Execute(ctx, map[string]any{"value": "must-not-run"}); err == nil {
		t.Fatal("instance accepted execution after local ownership loss")
	}
}
