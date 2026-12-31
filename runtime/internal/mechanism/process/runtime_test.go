package process

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/xiron-runtime/xiron/shared/protocol/executor/v1"
	"github.com/xiron-runtime/xiron/shared/runtimepin"
	executor "github.com/xiron-runtime/xiron/shared/types/executor"
	"github.com/xiron-runtime/xiron/shared/types/provider"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	echoSourceDir      = "../../../../examples/executors/echo"
	grpcEchoSource     = "testdata/grpcecho"
	stubbornSource     = "testdata/stubborn"
	delayedReadySource = "testdata/delayedready"
	envProbeSource     = "testdata/envprobe"
)

// fixtures are built once per test binary (see TestMain).
var fixtures struct {
	echoNative   string
	grpcEcho     string
	stubborn     string
	delayedReady string
	envProbe     string
}

func buildGo(srcDir, out string, env []string) error {
	cmd := exec.Command("go", "build", "-C", srcDir, "-o", out, ".")
	cmd.Env = append(os.Environ(), append([]string{"GOWORK=off"}, env...)...)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("go build (%s): %v\n%s", out, err, stderr.String())
	}
	return nil
}

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "xiron-process-fixtures-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	steps := []struct {
		src string
		out string
		env []string
	}{
		{echoSourceDir, filepath.Join(dir, "echo"), nil},
		{grpcEchoSource, filepath.Join(dir, "grpcecho"), nil},
		{stubbornSource, filepath.Join(dir, "stubborn"), nil},
		{delayedReadySource, filepath.Join(dir, "delayedready"), nil},
		{envProbeSource, filepath.Join(dir, "envprobe"), nil},
	}
	for _, s := range steps {
		if err := buildGo(s.src, s.out, s.env); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}

	fixtures.echoNative = filepath.Join(dir, "echo")
	fixtures.grpcEcho = filepath.Join(dir, "grpcecho")
	fixtures.stubborn = filepath.Join(dir, "stubborn")
	fixtures.delayedReady = filepath.Join(dir, "delayedready")
	fixtures.envProbe = filepath.Join(dir, "envprobe")

	code := m.Run()
	os.Exit(code)
}

func newSpec(typ, entrypoint string, protocol string, maxWorkers int) provider.Spec {
	return provider.Spec{
		Type:       typ,
		Version:    "1.0.0",
		Protocol:   protocol,
		Entrypoint: entrypoint,
		RootDir:    filepath.Dir(entrypoint),
		MaxWorkers: maxWorkers,
	}
}

func poolForTest(t *testing.T, instance provider.Instance) *workerPool {
	t.Helper()
	handle, ok := instance.(*workerPoolInstance)
	if !ok {
		t.Fatalf("provider instance is %T, want *workerPoolInstance", instance)
	}
	return handle.pool
}

type doneSignalContext struct {
	context.Context
	doneCalled chan struct{}
	doneOnce   sync.Once
}

func (c *doneSignalContext) Done() <-chan struct{} {
	c.doneOnce.Do(func() { close(c.doneCalled) })
	return c.Context.Done()
}

func TestStartRejectsMissingEntrypoint(t *testing.T) {
	rt := New(nil)
	spec := newSpec("example:echo", filepath.Join(t.TempDir(), "missing"), executor.ProtocolV1, 0)
	if _, err := rt.Start(context.Background(), spec); err == nil {
		t.Fatal("expected error for missing entrypoint")
	}
}

func TestStartRejectsUnknownProtocol(t *testing.T) {
	rt := New(nil)
	spec := newSpec("example:echo", fixtures.echoNative, "xiron/executor-v9", 0)
	if _, err := rt.Start(context.Background(), spec); err == nil {
		t.Fatal("expected error for unknown protocol")
	}
}

func TestLegacyJSONRoundTrip(t *testing.T) {
	rt := New(nil)
	defer rt.Close(context.Background())

	inst, err := rt.Start(context.Background(), newSpec("example:echo", fixtures.echoNative, executor.ProtocolJSONV1, 0))
	if err != nil {
		t.Fatal(err)
	}
	defer inst.Close(context.Background())

	resp, err := inst.Execute(context.Background(), &executor.Request{
		Params: map[string]any{"value": "hello"},
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if resp.Error != "" {
		t.Fatalf("unexpected error: %s", resp.Error)
	}
	if resp.Result["value"] != "hello" {
		t.Errorf("value = %v, want hello", resp.Result["value"])
	}
}

func TestLegacyJSONEnvironmentIsAllowlisted(t *testing.T) {
	t.Setenv("XIRON_TEST_SECRET", "must-not-be-inherited")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "must-not-be-inherited")

	rt := New(nil)
	defer rt.Close(context.Background())

	inst, err := rt.Start(context.Background(), newSpec("example:envprobe", fixtures.envProbe, executor.ProtocolJSONV1, 0))
	if err != nil {
		t.Fatal(err)
	}
	defer inst.Close(context.Background())

	resp, err := inst.Execute(context.Background(), &executor.Request{})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if resp.Error != "" {
		t.Fatalf("unexpected error: %s", resp.Error)
	}
	for _, key := range []string{"xiron_test_secret", "aws_secret_access_key"} {
		if got := resp.Result[key]; got != "" {
			t.Errorf("legacy JSON executor inherited %s = %v", key, got)
		}
	}
	if got := resp.Result["path"]; got == "" {
		t.Error("legacy JSON executor is missing the allowlisted PATH variable")
	}
}

func TestGRPCWorkerPoolRoundTrip(t *testing.T) {
	rt := New(nil)
	defer rt.Close(context.Background())

	inst, err := rt.Start(context.Background(), newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, 0))
	if err != nil {
		t.Fatal(err)
	}
	defer inst.Close(context.Background())

	resp, err := inst.Execute(context.Background(), &executor.Request{
		Params: map[string]any{"value": "hello"},
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if resp.Result["value"] != "hello" {
		t.Errorf("value = %v, want hello", resp.Result["value"])
	}
	if resp.Result["protocol"] != "grpc-test" {
		t.Errorf("protocol = %v, want grpc-test", resp.Result["protocol"])
	}
	if err := inst.Health(context.Background()); err != nil {
		t.Errorf("Health after execute: %v", err)
	}
}

func TestGRPCWorkerEnvironmentIsAllowlisted(t *testing.T) {
	t.Setenv("XIRON_TEST_SECRET", "must-not-be-inherited")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "must-not-be-inherited")

	rt := New(nil)
	defer rt.Close(context.Background())

	inst, err := rt.Start(context.Background(), newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer inst.Close(context.Background())

	resp, err := inst.Execute(context.Background(), &executor.Request{})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if resp.Result["xiron_test_secret"] != "" {
		t.Errorf("gRPC worker inherited XIRON_TEST_SECRET = %v", resp.Result["xiron_test_secret"])
	}
	if resp.Result["aws_secret_access_key"] != "" {
		t.Errorf("gRPC worker inherited AWS_SECRET_ACCESS_KEY = %v", resp.Result["aws_secret_access_key"])
	}
	if got := resp.Result["path"]; got == "" {
		t.Error("gRPC worker is missing the allowlisted PATH variable")
	}
}

func TestGRPCWorkerPoolReusesWorker(t *testing.T) {
	rt := New(nil)
	defer rt.Close(context.Background())

	inst, err := rt.Start(context.Background(), newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer inst.Close(context.Background())

	pool := poolForTest(t, inst)

	for i := 0; i < 3; i++ {
		if _, err := inst.Execute(context.Background(), &executor.Request{Params: map[string]any{"i": float64(i)}}); err != nil {
			t.Fatalf("Execute #%d: %v", i, err)
		}
	}

	if got := pool.workerCount(); got != 1 {
		t.Errorf("pool has %d workers, want 1 (reuse across executions)", got)
	}
}

// A worker whose invocation was abandoned is still busy inside the capability
// runtime process: cancelling the gRPC call tears down the client side only. It
// must not go back into the pool, or the next request would run two capabilities
// on one worker and report whichever finished first as the other's result.
func TestGRPCWorkerPoolDiscardsWorkerAfterAbortedInvocation(t *testing.T) {
	rt := New(nil)
	defer rt.Close(context.Background())

	inst, err := rt.Start(context.Background(), newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer inst.Close(context.Background())

	pool := poolForTest(t, inst)

	aborted, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := inst.Execute(aborted, &executor.Request{
		Params: map[string]any{"sleep_ms": float64(30000)},
	}); err == nil {
		t.Fatal("Execute with a deadline shorter than the capability = nil error, want a cancellation failure")
	}

	if got := pool.workerCount(); got != 0 {
		t.Fatalf("pool has %d workers after an aborted invocation, want 0 (the busy worker must not be reused)", got)
	}

	// The pool must still be usable: the discarded worker's slot is reclaimed so
	// the next request starts a replacement.
	resp, err := inst.Execute(context.Background(), &executor.Request{Params: map[string]any{"value": "after"}})
	if err != nil {
		t.Fatalf("Execute after an aborted invocation: %v", err)
	}
	if resp.Result["value"] != "after" {
		t.Errorf("value = %v, want after", resp.Result["value"])
	}
	if got := pool.workerCount(); got != 1 {
		t.Errorf("pool has %d workers, want 1 (a replacement for the discarded worker)", got)
	}
}

func TestGRPCWorkerPoolConcurrent(t *testing.T) {
	rt := New(nil)
	defer rt.Close(context.Background())

	inst, err := rt.Start(context.Background(), newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, 4))
	if err != nil {
		t.Fatal(err)
	}
	defer inst.Close(context.Background())

	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				resp, err := inst.Execute(context.Background(), &executor.Request{Params: map[string]any{"value": "hi"}})
				if err != nil {
					errs <- fmt.Errorf("goroutine %d Execute #%d: %w", g, i, err)
					return
				}
				if resp.Result["value"] != "hi" {
					errs <- fmt.Errorf("goroutine %d value = %v, want hi", g, resp.Result["value"])
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestGRPCWorkerPoolCloseShutsDownWorkers(t *testing.T) {
	rt := New(nil)

	inst, err := rt.Start(context.Background(), newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = rt.Close(context.Background())
	}()

	if _, err := inst.Execute(context.Background(), &executor.Request{Params: map[string]any{"value": "hi"}}); err != nil {
		t.Fatalf("Execute: %v", err)
	}

	pool := poolForTest(t, inst)
	if got := pool.workerCount(); got != 1 {
		t.Fatalf("pool has %d workers, want 1", got)
	}

	if err := inst.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if got := pool.workerCount(); got != 0 {
		t.Errorf("pool retains %d workers after Close, want 0", got)
	}
}

// TestLegacyJSONCloseIsNoOp verifies closing a legacy instance does not break
// the runtime (the process is owned by the execution, not the instance).
func TestLegacyJSONCloseIsNoOp(t *testing.T) {
	rt := New(nil)
	defer rt.Close(context.Background())

	inst, err := rt.Start(context.Background(), newSpec("example:echo", fixtures.echoNative, executor.ProtocolJSONV1, 0))
	if err != nil {
		t.Fatal(err)
	}
	if err := inst.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	resp, err := inst.Execute(context.Background(), &executor.Request{Params: map[string]any{"value": "after"}})
	if err != nil {
		t.Fatalf("Execute after Close: %v", err)
	}
	if resp.Result["value"] != "after" {
		t.Errorf("value = %v, want after", resp.Result["value"])
	}
}

// TestPoolIsSharedAcrossInstancesAndSurvivesHolderRelease is a regression test
// for the shared-pool lifetime defect: every instance of an assembly is handed
// the same worker pool, and releasing one holder must not terminate workers that
// another holder is still using. Before the fix, starting a second instance
// closed and replaced the first instance's pool, so the first instance's
// in-flight executions were killed.
func TestPoolIsSharedAcrossInstancesAndSurvivesHolderRelease(t *testing.T) {
	rt := New(nil)
	defer func() { _ = rt.Close(context.Background()) }()

	spec := newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, 1)

	first, err := rt.Start(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	second, err := rt.Start(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}

	firstPool := poolForTest(t, first)
	secondPool := poolForTest(t, second)

	if firstPool != secondPool {
		t.Fatal("two Start calls for the same executor returned different pools; workers are not being shared")
	}

	// Warm the pool so there is a worker to preserve.
	if _, err := first.Execute(context.Background(), &executor.Request{Params: map[string]any{"value": "hi"}}); err != nil {
		t.Fatalf("first Execute: %v", err)
	}
	if got := firstPool.workerCount(); got != 1 {
		t.Fatalf("pool has %d workers, want 1", got)
	}

	// Releasing one holder must leave the pool usable for the other holder.
	if err := first.Close(context.Background()); err != nil {
		t.Fatalf("closing first holder: %v", err)
	}
	if err := first.Close(context.Background()); err != nil {
		t.Fatalf("repeated close of first holder: %v", err)
	}
	if _, err := first.Execute(context.Background(), &executor.Request{}); err == nil {
		t.Fatal("Execute on a closed instance unexpectedly succeeded")
	}

	firstPool.mu.Lock()
	holders := firstPool.holders
	firstPool.mu.Unlock()
	if holders != 1 {
		t.Fatalf("holders after repeated Close = %d, want 1 for the second instance", holders)
	}

	if got := firstPool.workerCount(); got != 1 {
		t.Fatalf("pool has %d workers after one holder released, want 1 (second holder still active)", got)
	}

	resp, err := second.Execute(context.Background(), &executor.Request{Params: map[string]any{"value": "still-here"}})
	if err != nil {
		t.Fatalf("second Execute after first holder released: %v", err)
	}
	if resp.Result["value"] != "still-here" {
		t.Errorf("value = %v, want still-here", resp.Result["value"])
	}

	// Releasing the last holder tears the pool down.
	if err := second.Close(context.Background()); err != nil {
		t.Fatalf("closing second holder: %v", err)
	}
	if got := firstPool.workerCount(); got != 0 {
		t.Errorf("pool has %d workers after last holder released, want 0", got)
	}
}

// TestProviderCloseDoesNotWaitOnGenerationPinAcquisitionUnderProviderLock
// verifies pin acquisition happens outside Provider.mu and that a pin acquired
// after Close begins is released instead of publishing an unreachable pool.
// TestConcurrentProviderStartsShareOnePinAcquisition verifies that moving
// generation-pin acquisition outside Provider.mu does not permit duplicate
// pool construction for the same immutable runtime identity.
func TestConcurrentProviderStartsShareOnePinAcquisition(t *testing.T) {
	root := t.TempDir()
	entrypoint := filepath.Join(root, "runtime")
	if err := os.WriteFile(entrypoint, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	pin := &countingGenerationPin{}
	acquisitions := 0
	spec := provider.Spec{
		Type: "example:concurrent-pool-creation", Version: "1.0.0", Digest: "sha256:concurrent-pool",
		Protocol: executor.ProtocolV1, Entrypoint: entrypoint, RootDir: root,
		AcquireGenerationPin: func(context.Context) (io.Closer, error) {
			acquisitions++
			close(entered)
			<-release
			return pin, nil
		},
	}
	r := New(slog.New(slog.DiscardHandler))
	defer func() { _ = r.Close(context.Background()) }()

	type startResult struct {
		instance provider.Instance
		err      error
	}
	results := make(chan startResult, 2)
	go func() {
		instance, err := r.Start(context.Background(), spec)
		results <- startResult{instance: instance, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("first Start did not begin pin acquisition")
	}
	go func() {
		instance, err := r.Start(context.Background(), spec)
		results <- startResult{instance: instance, err: err}
	}()
	// Give the second Start an opportunity to join the in-flight reservation.
	time.Sleep(20 * time.Millisecond)
	close(release)

	first := <-results
	second := <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("concurrent Start errors: first=%v second=%v", first.err, second.err)
	}
	if acquisitions != 1 {
		t.Fatalf("generation-pin acquisitions = %d, want exactly 1", acquisitions)
	}
	firstPool := poolForTest(t, first.instance)
	secondPool := poolForTest(t, second.instance)
	if firstPool != secondPool {
		t.Fatal("concurrent Starts published distinct pools for the same identity")
	}
	if err := first.instance.Close(context.Background()); err != nil {
		t.Fatalf("close first instance: %v", err)
	}
	if got := pin.closeCount(); got != 0 {
		t.Fatalf("pin closed while second holder remained: close count %d", got)
	}
	if err := second.instance.Close(context.Background()); err != nil {
		t.Fatalf("close second instance: %v", err)
	}
	if got := pin.closeCount(); got != 1 {
		t.Fatalf("pin close count after final holder = %d, want 1", got)
	}
}

func TestConcurrentProviderStartRetriesAfterCreatorCancellation(t *testing.T) {
	root := t.TempDir()
	entrypoint := filepath.Join(root, "runtime")
	if err := os.WriteFile(entrypoint, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}

	firstAcquisition := make(chan struct{})
	var mu sync.Mutex
	acquisitions := 0
	pin := &countingGenerationPin{}
	spec := provider.Spec{
		Type: "example:creator-cancellation", Version: "1.0.0", Digest: "sha256:creator-cancellation",
		Protocol: executor.ProtocolV1, Entrypoint: entrypoint, RootDir: root,
		AcquireGenerationPin: func(ctx context.Context) (io.Closer, error) {
			mu.Lock()
			acquisitions++
			attempt := acquisitions
			mu.Unlock()
			if attempt == 1 {
				close(firstAcquisition)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return pin, nil
		},
	}
	r := New(slog.New(slog.DiscardHandler))
	defer func() { _ = r.Close(context.Background()) }()

	creatorCtx, cancelCreator := context.WithCancel(context.Background())
	creatorResult := make(chan error, 1)
	go func() {
		_, err := r.Start(creatorCtx, spec)
		creatorResult <- err
	}()
	select {
	case <-firstAcquisition:
	case <-time.After(time.Second):
		t.Fatal("creator did not begin generation-pin acquisition")
	}

	type waiterStartResult struct {
		instance provider.Instance
		err      error
	}
	waiterResult := make(chan waiterStartResult, 1)
	go func() {
		instance, err := r.Start(context.Background(), spec)
		waiterResult <- waiterStartResult{instance: instance, err: err}
	}()
	// Allow the second caller to observe and join the active creation
	// reservation before cancelling the caller that owns it.
	time.Sleep(25 * time.Millisecond)
	cancelCreator()

	if err := <-creatorResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("creator Start error = %v, want context.Canceled", err)
	}
	waiter := <-waiterResult
	if waiter.err != nil {
		t.Fatalf("independent waiter inherited creator cancellation: %v", waiter.err)
	}
	if waiter.instance == nil {
		t.Fatal("waiter Start returned a nil instance")
	}
	mu.Lock()
	gotAcquisitions := acquisitions
	mu.Unlock()
	if gotAcquisitions != 2 {
		t.Fatalf("generation-pin acquisitions = %d, want creator attempt plus waiter retry", gotAcquisitions)
	}
	if err := waiter.instance.Close(context.Background()); err != nil {
		t.Fatalf("close waiter instance: %v", err)
	}
	if got := pin.closeCount(); got != 1 {
		t.Fatalf("generation pin close count = %d, want 1", got)
	}
}

// TestProviderCloseCancelsCooperativePinAcquisition verifies provider shutdown
// propagates cancellation to an in-flight generation-pin acquisition instead
// of waiting for the Start caller's independent context to expire.
type retryableWorkerContainment struct {
	mu       sync.Mutex
	attempts int
	failures int
	blockAt  int
	release  <-chan struct{}
}

func (c *retryableWorkerContainment) Close() error {
	return c.CloseContext(context.Background())
}

func (c *retryableWorkerContainment) WaitForWorkerDescendants(ctx context.Context) error {
	return c.CloseContext(ctx)
}

func (c *retryableWorkerContainment) CloseContext(context.Context) error {
	c.mu.Lock()
	c.attempts++
	attempt := c.attempts
	failures := c.failures
	block := c.blockAt == attempt
	release := c.release
	c.mu.Unlock()

	// Tests can hold a specific retry after it has started without holding
	// the counter mutex. This makes intermediate recovery-state assertions
	// deterministic even when the race detector heavily delays the test goroutine.
	if block && release != nil {
		<-release
	}
	if failures == 0 {
		failures = 1
	}
	if attempt <= failures {
		return fmt.Errorf("simulated transient containment query failure %d", attempt)
	}
	return nil
}

func TestShutdownContainmentRoundKeepsIncidentRecoverableAfterPartialSuccess(t *testing.T) {
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:partial-shutdown-containment-round"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin,
	)
	pool.containmentRecoveryInterval = 10 * time.Millisecond
	id := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID:                           424256,
		RuntimeType:                   "example:partial-shutdown-containment-round",
		State:                         ProcessCleanupIncidentAwaitingContainment,
		ProcessReaped:                 true,
		GenerationPinDescriptorClosed: true,
		SocketDirectoryRemoved:        true,
	})
	first := &retryableWorkerContainment{failures: 1}
	second := &retryableWorkerContainment{failures: 3}
	retained := []retainedWorkerContainment{
		{closer: first, incidentID: id},
		{closer: second, incidentID: id},
	}
	retainWorkerContainmentQuarantine(retained)
	defer func() {
		releaseWorkerContainmentQuarantine(retained)
		processCleanupIncidents.Lock()
		delete(processCleanupIncidents.records, id)
		processCleanupIncidents.Unlock()
	}()

	pending, failures := closeWorkerContainmentRecoveryBatch(context.Background(), []retainedWorkerContainment{
		{closer: first, incidentID: id},
		{closer: second, incidentID: id},
	})
	if len(failures) != 1 || len(pending) != 1 || !sameWorkerCloser(pending[0].closer, second) {
		t.Fatalf("initial shutdown round failures/pending = %d/%d, want only second handle pending", len(failures), len(pending))
	}
	if !processCleanupIncidentCanRecoverContainment(id) {
		t.Fatalf("incident lost containment-recovery eligibility after partial handle success: %+v", ProcessCleanupIncidents())
	}
	quarantined := 0
	for _, item := range ProcessCleanupQuarantine().ContainmentQuarantines {
		if item.IncidentID == id {
			quarantined++
		}
	}
	if quarantined != 1 {
		t.Fatalf("quarantined handles after partial success = %d, want only the failed sibling", quarantined)
	}
	if !pool.startRetainedContainmentRecovery(pending) {
		t.Fatal("recovery owner rejected incident after partial shutdown success")
	}
	deadline := time.After(2 * time.Second)
	for pin.closeCount() == 0 {
		select {
		case <-deadline:
			t.Fatal("generation pin was not released after remaining handle recovered")
		case <-time.After(5 * time.Millisecond):
		}
	}
	if pin.closeCount() != 1 {
		t.Fatalf("generation pin close count = %d, want 1", pin.closeCount())
	}
	for _, item := range ProcessCleanupQuarantine().ContainmentQuarantines {
		if item.IncidentID == id {
			t.Fatalf("recovered containment handle remains quarantined: %+v", item)
		}
	}
	var got *ProcessCleanupIncident
	for _, incident := range ProcessCleanupIncidents() {
		if incident.ID == id {
			copy := incident
			got = &copy
			break
		}
	}
	if got == nil || got.State != ProcessCleanupIncidentRecovered ||
		!processCleanupIncidentResolved(*got) || got.ContainmentAttempts != 7 {
		t.Fatalf("incident did not resolve after remaining handle closed: %+v", got)
	}
}

func TestRetainedContainmentRecoveryWaitsForEveryHandle(t *testing.T) {
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:multi-handle-containment-recovery"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin,
	)
	pool.containmentRecoveryInterval = 10 * time.Millisecond
	id := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID:                           424257,
		RuntimeType:                   "example:multi-handle-containment-recovery",
		State:                         ProcessCleanupIncidentAwaitingContainment,
		ProcessReaped:                 true,
		DescendantsConfirmed:          false,
		GenerationPinDescriptorClosed: true,
		SocketDirectoryRemoved:        true,
		ContainmentClosed:             false,
	})
	// The first handle succeeds during the first recovery round. The second
	// needs another round, so incident-level containment must remain open
	// until that second independent native handle is also closed.
	first := &retryableWorkerContainment{failures: 1}
	second := &retryableWorkerContainment{failures: 3}
	retained := []retainedWorkerContainment{
		{closer: first, incidentID: id},
		{closer: second, incidentID: id},
	}
	if !pool.startRetainedContainmentRecovery(retained) {
		t.Fatal("multi-handle containment recovery owner was not started")
	}
	visible := 0
	for _, item := range ProcessCleanupQuarantine().ContainmentQuarantines {
		if item.IncidentID == id {
			visible++
		}
	}
	if visible != len(retained) {
		t.Fatalf("quarantined handles during recovery = %d, want %d", visible, len(retained))
	}

	deadline := time.After(2 * time.Second)
	for pin.closeCount() == 0 {
		select {
		case <-deadline:
			t.Fatal("generation pin was not released after every containment handle closed")
		case <-time.After(5 * time.Millisecond):
		}
	}
	if got := pin.closeCount(); got != 1 {
		t.Fatalf("generation pin close count = %d, want 1", got)
	}
	for _, item := range ProcessCleanupQuarantine().ContainmentQuarantines {
		if item.IncidentID == id {
			t.Fatalf("successfully recovered handle remains quarantined: %+v", item)
		}
	}
	var incident *ProcessCleanupIncident
	for _, candidate := range ProcessCleanupIncidents() {
		if candidate.ID == id {
			copy := candidate
			incident = &copy
			break
		}
	}
	if incident == nil || incident.State != ProcessCleanupIncidentRecovered ||
		!processCleanupIncidentResolved(*incident) || incident.ContainmentAttempts != 7 {
		t.Fatalf("incident was not reconciled after all native handles closed: %+v", incident)
	}
	first.mu.Lock()
	firstAttempts := first.attempts
	first.mu.Unlock()
	second.mu.Lock()
	secondAttempts := second.attempts
	second.mu.Unlock()
	if firstAttempts != 2 || secondAttempts != 4 {
		t.Fatalf("native containment close attempts = first:%d second:%d, want 2 and 4", firstAttempts, secondAttempts)
	}
}

func TestLateReapRecoveryCoordinatesPendingContainment(t *testing.T) {
	pin := &countingGenerationPin{}
	pool := newWorkerPool(provider.Spec{Type: "example:late-reap-containment-recovery"}, executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin)
	pool.containmentRecoveryInterval = 10 * time.Millisecond
	id := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID:                           424258,
		RuntimeType:                   "example:late-reap-containment-recovery",
		State:                         ProcessCleanupIncidentAwaitingReap,
		ProcessReaped:                 false,
		DescendantsConfirmed:          false,
		GenerationPinDescriptorClosed: false,
		SocketDirectoryRemoved:        true,
		ContainmentClosed:             false,
		Error:                         "process reap and containment cleanup are pending",
	})
	done := make(chan struct{})
	containment := &retryableWorkerContainment{failures: 1}
	retained := []retainedWorkerContainment{{closer: containment, incidentID: id}}
	if !pool.startLateReapPinRecovery(
		[]lateReapRecovery{{incidentID: id, done: done}}, retained,
	) {
		t.Fatal("coordinated late-reap recovery owner was not started")
	}
	defer func() {
		releaseWorkerContainmentQuarantine(retained)
		processCleanupIncidents.Lock()
		delete(processCleanupIncidents.records, id)
		processCleanupIncidents.Unlock()
	}()
	visible := 0
	for _, item := range ProcessCleanupQuarantine().ContainmentQuarantines {
		if item.IncidentID == id {
			visible++
		}
	}
	if visible != 1 {
		t.Fatalf("containment handles visible while waiting for original Wait = %d, want 1", visible)
	}
	updateProcessCleanupIncidentReapResult(id, true, false, nil)
	close(done)

	deadline := time.After(2 * time.Second)
	for pin.closeCount() == 0 {
		select {
		case <-deadline:
			t.Fatal("generation pin was not released after both process and containment proofs completed")
		case <-time.After(5 * time.Millisecond):
		}
	}
	if pin.closeCount() != 1 {
		t.Fatalf("generation pin close count = %d, want 1", pin.closeCount())
	}
	for _, item := range ProcessCleanupQuarantine().ContainmentQuarantines {
		if item.IncidentID == id {
			t.Fatalf("late-reap recovered containment remains quarantined: %+v", item)
		}
	}
	var recovered bool
	for _, incident := range ProcessCleanupIncidents() {
		if incident.ID == id {
			recovered = incident.State == ProcessCleanupIncidentRecovered &&
				processCleanupIncidentResolved(incident) && incident.ContainmentAttempts == 3
		}
	}
	if !recovered {
		t.Fatalf("coordinated cleanup incident was not fully reconciled: %+v", ProcessCleanupIncidents())
	}
}

func TestLateReapRecoveryCoordinatesIndependentContainmentIncident(t *testing.T) {
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:mixed-cleanup-recovery"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin,
	)
	pool.containmentRecoveryInterval = 10 * time.Millisecond
	lateID := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID: 424271, RuntimeType: "example:mixed-cleanup-recovery",
		State:                  ProcessCleanupIncidentAwaitingReap,
		SocketDirectoryRemoved: true,
	})
	containmentID := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID: 424272, RuntimeType: "example:mixed-cleanup-recovery",
		State:         ProcessCleanupIncidentAwaitingContainment,
		ProcessReaped: true, GenerationPinDescriptorClosed: true,
		SocketDirectoryRemoved: true,
	})
	done := make(chan struct{})
	lateHandle := &retryableWorkerContainment{}
	independentHandle := &retryableWorkerContainment{failures: 3}
	handles := []retainedWorkerContainment{
		{closer: lateHandle, incidentID: lateID},
		// A repeated reference to the same incident-owned native handle must
		// be normalized before any CloseContext call is made.
		{closer: lateHandle, incidentID: lateID},
		{closer: independentHandle, incidentID: containmentID},
	}
	if !pool.startLateReapPinRecovery(
		[]lateReapRecovery{{incidentID: lateID, done: done}}, handles,
	) {
		t.Fatal("mixed cleanup recovery owner was not started")
	}
	defer func() {
		releaseWorkerContainmentQuarantine(handles)
		processCleanupIncidents.Lock()
		delete(processCleanupIncidents.records, lateID)
		delete(processCleanupIncidents.records, containmentID)
		processCleanupIncidents.Unlock()
	}()
	for _, id := range []uint64{lateID, containmentID} {
		visible := 0
		for _, item := range ProcessCleanupQuarantine().ContainmentQuarantines {
			if item.IncidentID == id {
				visible++
			}
		}
		if visible != 1 {
			t.Fatalf("incident %d visible quarantine handles = %d, want 1", id, visible)
		}
	}
	updateProcessCleanupIncidentReapResult(lateID, true, false, nil)
	close(done)

	deadline := time.After(2 * time.Second)
	for pin.closeCount() == 0 {
		select {
		case <-deadline:
			t.Fatal("shared generation pin was not released after mixed cleanup recovery")
		case <-time.After(5 * time.Millisecond):
		}
	}
	if got := pin.closeCount(); got != 1 {
		t.Fatalf("shared generation pin close count = %d, want 1", got)
	}
	for _, id := range []uint64{lateID, containmentID} {
		var found bool
		for _, incident := range ProcessCleanupIncidents() {
			if incident.ID == id {
				found = true
				if incident.State != ProcessCleanupIncidentRecovered || !processCleanupIncidentResolved(incident) {
					t.Fatalf("incident %d not fully recovered: %+v", id, incident)
				}
			}
		}
		if !found {
			t.Fatalf("cleanup incident %d disappeared before verification", id)
		}
		for _, item := range ProcessCleanupQuarantine().ContainmentQuarantines {
			if item.IncidentID == id {
				t.Fatalf("recovered incident %d remains quarantined: %+v", id, item)
			}
		}
	}
	independentHandle.mu.Lock()
	attempts := independentHandle.attempts
	independentHandle.mu.Unlock()
	if attempts != 4 {
		t.Fatalf("independent containment close attempts = %d, want 4", attempts)
	}
	lateHandle.mu.Lock()
	lateAttempts := lateHandle.attempts
	lateHandle.mu.Unlock()
	if lateAttempts != 2 {
		t.Fatalf("duplicate late-reap handle close attempts = %d, want the bounded retry pair (not duplicate batch processing)", lateAttempts)
	}
}

func TestRecoveryContainmentNormalizationRejectsAliasedOwnership(t *testing.T) {
	handle := &retryableWorkerContainment{}
	normalized, ok := normalizeWorkerContainments([]retainedWorkerContainment{
		{closer: handle, incidentID: 7001},
		{closer: handle, incidentID: 7001},
	})
	if !ok || len(normalized) != 1 {
		t.Fatalf("same-incident duplicate normalization = (%d, %v), want (1, true)", len(normalized), ok)
	}
	if _, ok := normalizeWorkerContainments([]retainedWorkerContainment{
		{closer: handle, incidentID: 7001},
		{closer: handle, incidentID: 7002},
	}); ok {
		t.Fatal("one native closer was accepted as independently owned by two incidents")
	}
	if normalized, ok := normalizeWorkerContainments([]retainedWorkerContainment{
		{closer: handle, incidentID: 0},
	}); !ok || len(normalized) != 1 {
		t.Fatal("uncorrelated containment handle was rejected before synchronous cleanup")
	}
	if processCleanupIncidentCanRecoverContainment(0) {
		t.Fatal("zero incident ID unexpectedly qualified for asynchronous recovery")
	}
}

type successfulContextWorkerContainment struct {
	mu       sync.Mutex
	attempts int
}

func (c *successfulContextWorkerContainment) Close() error {
	return c.CloseContext(context.Background())
}

func (c *successfulContextWorkerContainment) CloseContext(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.attempts++
	return nil
}

func TestContainmentRecoveryBatchReportsInvalidUncorrelatedHandles(t *testing.T) {
	handle := &retryableWorkerContainment{}
	pending, failures := closeWorkerContainmentRecoveryBatch(context.Background(), []retainedWorkerContainment{
		{closer: handle, incidentID: 0},
		{closer: handle, incidentID: 1},
	})
	if len(pending) != 2 {
		t.Fatalf("cross-incident aliased batch retained handles = %d, want both original references", len(pending))
	}
	if failures[0] == nil {
		t.Fatal("invalid uncorrelated batch did not expose a batch-level failure")
	}
	handle.mu.Lock()
	attempts := handle.attempts
	handle.mu.Unlock()
	if attempts != 0 {
		t.Fatalf("invalid uncorrelated batch invoked native CloseContext %d times, want zero", attempts)
	}
}

func TestPoolShutdownRetainsGenerationPinForInvalidUncorrelatedContainment(t *testing.T) {
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:uncorrelated-containment-shutdown"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin,
	)
	handle := &retryableWorkerContainment{failures: 100}
	retained := []retainedWorkerContainment{
		{closer: handle, incidentID: 0},
		{closer: handle, incidentID: 1},
	}
	pool.retainedContainments = append([]retainedWorkerContainment(nil), retained...)
	defer func() {
		releaseWorkerContainmentQuarantine(retained)
		releaseWorkerGenerationPinQuarantine(pin)
	}()

	pool.shutdownWorkers(context.Background())
	if pool.shutdownErr == nil {
		t.Fatal("pool shutdown reported success after rejecting an aliased uncorrelated containment batch")
	}
	if got := pin.closeCount(); got != 0 {
		t.Fatalf("generation pin Close calls = %d, want zero while containment ownership is unresolved", got)
	}
	handle.mu.Lock()
	attempts := handle.attempts
	handle.mu.Unlock()
	if attempts != 0 {
		t.Fatalf("cross-incident aliased batch invoked native containment close %d times, want zero", attempts)
	}
	if snapshot := ProcessCleanupQuarantine(); snapshot.ContainmentHandles == 0 || snapshot.GenerationPins == 0 {
		t.Fatalf("unresolved uncorrelated containment and generation pin were not retained: %+v", snapshot)
	}
}

func TestContainmentRecoveryBatchClosesSameIncidentHandleOnlyOnce(t *testing.T) {
	id := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID: 424273, RuntimeType: "example:deduplicated-recovery-batch",
		State: ProcessCleanupIncidentRecovering, ProcessReaped: true,
		GenerationPinDescriptorClosed: true, SocketDirectoryRemoved: true,
	})
	handle := &successfulContextWorkerContainment{}
	pending, failures := closeWorkerContainmentRecoveryBatch(context.Background(), []retainedWorkerContainment{
		{closer: handle, incidentID: id},
		{closer: handle, incidentID: id},
	})
	defer func() {
		releaseWorkerContainmentQuarantine([]retainedWorkerContainment{{closer: handle, incidentID: id}})
		releaseWorkerContainmentRecovery([]retainedWorkerContainment{{closer: handle, incidentID: id}})
		processCleanupIncidents.Lock()
		delete(processCleanupIncidents.records, id)
		processCleanupIncidents.Unlock()
	}()
	if len(pending) != 0 || len(failures) != 0 {
		t.Fatalf("deduplicated recovery batch = pending:%d failures:%v, want complete success", len(pending), failures)
	}
	handle.mu.Lock()
	attempts := handle.attempts
	handle.mu.Unlock()
	if attempts != 1 {
		t.Fatalf("duplicate same-incident native handle received %d close attempts, want exactly one", attempts)
	}
}

func TestMixedRecoveryRejectsCloserSharedAcrossIncidents(t *testing.T) {
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:aliased-cleanup-recovery"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin,
	)
	firstID := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID: 424281, RuntimeType: "example:aliased-cleanup-recovery",
		State: ProcessCleanupIncidentAwaitingReap, SocketDirectoryRemoved: true,
	})
	secondID := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID: 424282, RuntimeType: "example:aliased-cleanup-recovery",
		State:         ProcessCleanupIncidentAwaitingContainment,
		ProcessReaped: true, GenerationPinDescriptorClosed: true,
		SocketDirectoryRemoved: true,
	})
	defer func() {
		processCleanupIncidents.Lock()
		delete(processCleanupIncidents.records, firstID)
		delete(processCleanupIncidents.records, secondID)
		processCleanupIncidents.Unlock()
	}()
	done := make(chan struct{})
	shared := &retryableWorkerContainment{}
	if pool.startLateReapPinRecovery(
		[]lateReapRecovery{{incidentID: firstID, done: done}},
		[]retainedWorkerContainment{
			{closer: shared, incidentID: firstID},
			{closer: shared, incidentID: secondID},
		},
	) {
		t.Fatal("recovery accepted one native closer as owned by two incidents")
	}
	for _, incident := range ProcessCleanupIncidents() {
		if incident.ID == firstID && incident.State != ProcessCleanupIncidentAwaitingReap {
			t.Fatalf("late-reap incident changed state after rejected transfer: %+v", incident)
		}
		if incident.ID == secondID && incident.State != ProcessCleanupIncidentAwaitingContainment {
			t.Fatalf("containment incident changed state after rejected transfer: %+v", incident)
		}
	}
	shared.mu.Lock()
	attempts := shared.attempts
	shared.mu.Unlock()
	if attempts != 0 || pin.closeCount() != 0 {
		t.Fatalf("rejected transfer touched resources: close attempts=%d pin closes=%d", attempts, pin.closeCount())
	}
}

func TestLateReapRecoveryDoesNotCloseContainmentWithoutExitProof(t *testing.T) {
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:late-reap-no-exit-proof"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin,
	)
	pool.containmentRecoveryInterval = time.Millisecond
	id := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID:                    424261,
		RuntimeType:            "example:late-reap-no-exit-proof",
		State:                  ProcessCleanupIncidentAwaitingReap,
		SocketDirectoryRemoved: true,
		ContainmentClosed:      false,
	})
	done := make(chan struct{})
	containment := &retryableWorkerContainment{failures: 0}
	if !pool.startLateReapPinRecovery(
		[]lateReapRecovery{{incidentID: id, done: done}},
		[]retainedWorkerContainment{{closer: containment, incidentID: id}},
	) {
		t.Fatal("late-reap recovery owner was not started")
	}
	updateProcessCleanupIncidentReapResult(id, false, false, errors.New("wait returned without process state"))
	close(done)

	deadline := time.After(time.Second)
	for {
		retainedWorkerContainments.Lock()
		retained := false
		for _, item := range retainedWorkerContainments.items {
			if item.item.incidentID == id {
				retained = true
				break
			}
		}
		retainedWorkerContainments.Unlock()
		if retained {
			break
		}
		select {
		case <-deadline:
			t.Fatal("containment handle was not transferred to process-lifetime quarantine")
		case <-time.After(time.Millisecond):
		}
	}
	containment.mu.Lock()
	attempts := containment.attempts
	containment.mu.Unlock()
	if attempts != 0 {
		t.Fatalf("containment close attempts without process exit proof = %d, want 0", attempts)
	}
	if pin.closeCount() != 0 {
		t.Fatalf("generation pin close count = %d, want 0 without process exit proof", pin.closeCount())
	}
	retainedWorkerContainments.Lock()
	keptContainments := retainedWorkerContainments.items[:0]
	for _, item := range retainedWorkerContainments.items {
		if item.item.incidentID != id {
			keptContainments = append(keptContainments, item)
		}
	}
	retainedWorkerContainments.items = keptContainments
	retainedWorkerContainments.Unlock()
	retainedWorkerGenerationPins.Lock()
	for i, candidate := range retainedWorkerGenerationPins.pins {
		if candidate.closer == pin {
			retainedWorkerGenerationPins.pins = append(retainedWorkerGenerationPins.pins[:i], retainedWorkerGenerationPins.pins[i+1:]...)
			break
		}
	}
	retainedWorkerGenerationPins.Unlock()
}

func TestProcessCleanupQuarantineReportsStableIncidentSnapshot(t *testing.T) {
	id := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID:                    424262,
		RuntimeType:            "example:quarantine-diagnostics",
		State:                  ProcessCleanupIncidentAwaitingReap,
		SocketDirectoryRemoved: true,
	})
	containment := &retryableWorkerContainment{failures: 10}
	secondContainment := &retryableWorkerContainment{failures: 10}
	pin := &countingGenerationPin{}
	retainWorkerContainmentQuarantine([]retainedWorkerContainment{
		{closer: containment, incidentID: id},
		{closer: containment, incidentID: id},
		{closer: secondContainment, incidentID: id},
	})
	retainWorkerGenerationPin(pin)
	// A pool and its asynchronous recovery owner can converge on the same
	// failure path; retaining the same pointer-backed pin twice must not
	// inflate quarantine accounting or create duplicate ownership references.
	retainWorkerGenerationPin(pin)

	got := ProcessCleanupQuarantine()
	incidentHandles := 0
	for _, retained := range got.ContainmentQuarantines {
		if retained.IncidentID == id {
			incidentHandles++
		}
	}
	if incidentHandles != 2 {
		t.Fatalf("quarantined handles for incident %d = %d, want 2 (same-handle dedup, distinct-handle retention)", id, incidentHandles)
	}
	retainedWorkerGenerationPins.Lock()
	var pinID uint64
	for _, retained := range retainedWorkerGenerationPins.pins {
		if retained.closer == pin {
			pinID = retained.id
			break
		}
	}
	retainedWorkerGenerationPins.Unlock()
	pinInSnapshot := false
	for _, retained := range got.GenerationPinQuarantines {
		if retained.ID == pinID && pinID != 0 {
			pinInSnapshot = true
			break
		}
	}
	if !pinInSnapshot {
		t.Fatal("generation pin was not retained in the quarantine snapshot")
	}
	found := false
	for i, gotID := range got.IncidentIDs {
		if i > 0 && got.IncidentIDs[i-1] >= gotID {
			t.Fatalf("quarantine incident IDs are not strictly sorted: %v", got.IncidentIDs)
		}
		if gotID == id {
			found = true
		}
	}
	if !found {
		t.Fatalf("quarantine snapshot omitted incident %d: %v", id, got.IncidentIDs)
	}

	// Remove test-owned global references so this test does not affect later
	// diagnostics or retain fixture resources for the rest of the test process.
	retainedWorkerContainments.Lock()
	filtered := retainedWorkerContainments.items[:0]
	for _, item := range retainedWorkerContainments.items {
		if item.item.incidentID != id {
			filtered = append(filtered, item)
		}
	}
	retainedWorkerContainments.items = filtered
	retainedWorkerContainments.Unlock()
	retainedWorkerGenerationPins.Lock()
	for i, candidate := range retainedWorkerGenerationPins.pins {
		if candidate.closer == pin {
			retainedWorkerGenerationPins.pins = append(retainedWorkerGenerationPins.pins[:i], retainedWorkerGenerationPins.pins[i+1:]...)
			break
		}
	}
	retainedWorkerGenerationPins.Unlock()
}

func TestPoolDeduplicatesRetainedCleanupOwnership(t *testing.T) {
	pool := newWorkerPool(provider.Spec{Type: "example:deduplicated-cleanup-ownership"}, executor.ProtocolV1, 1, slog.New(slog.DiscardHandler))
	id := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID:                           424260,
		RuntimeType:                   "example:deduplicated-cleanup-ownership",
		State:                         ProcessCleanupIncidentAwaitingReap,
		SocketDirectoryRemoved:        true,
		GenerationPinDescriptorClosed: false,
	})
	closer := &retryableWorkerContainment{}
	secondCloser := &retryableWorkerContainment{}
	done := make(chan struct{})
	var registrations sync.WaitGroup
	for range 8 {
		registrations.Add(1)
		go func() {
			defer registrations.Done()
			pool.retainWorkerContainmentIncident(closer, id)
			pool.retainLateReapRecovery(id, done)
		}()
	}
	registrations.Wait()
	// A second native handle under the same cleanup transaction is separate
	// ownership and must not be discarded by incident-level deduplication.
	pool.retainWorkerContainmentIncident(secondCloser, id)

	pool.mu.Lock()
	containmentCount := len(pool.retainedContainments)
	reapCount := len(pool.lateReapRecoveries)
	pool.mu.Unlock()
	if containmentCount != 2 || reapCount != 1 {
		t.Fatalf("retained ownership entries = containment:%d reap:%d, want two distinct handles and one reap observer", containmentCount, reapCount)
	}
}

func TestLateReapRecoveryRefusalRetainsContainmentAndPin(t *testing.T) {
	pin := &countingGenerationPin{}
	pool := newWorkerPool(provider.Spec{Type: "example:late-reap-containment-quarantine"}, executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin)
	id := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID:                           424259,
		RuntimeType:                   "example:late-reap-containment-quarantine",
		State:                         ProcessCleanupIncidentAwaitingReap,
		ProcessReaped:                 false,
		DescendantsConfirmed:          false,
		GenerationPinDescriptorClosed: false,
		SocketDirectoryRemoved:        true,
		ContainmentClosed:             false,
		Error:                         "containment retry is not context-aware",
	})
	done := make(chan struct{})
	close(done)
	legacy := workerContainmentFunc(func() error { return nil })
	pool.mu.Lock()
	pool.lateReapRecoveries = append(pool.lateReapRecoveries, lateReapRecovery{incidentID: id, done: done})
	pool.retainedContainments = append(pool.retainedContainments, retainedWorkerContainment{closer: legacy, incidentID: id})
	pool.mu.Unlock()

	pool.shutdownWorkers(context.Background())
	pool.mu.Lock()
	retained := len(pool.retainedContainments)
	pool.mu.Unlock()
	if retained != 1 {
		t.Fatalf("containment handles retained after refused recovery transfer = %d, want 1", retained)
	}
	retainedWorkerContainments.Lock()
	quarantined := false
	for _, item := range retainedWorkerContainments.items {
		if item.item.incidentID == id {
			quarantined = true
			break
		}
	}
	retainedWorkerContainments.Unlock()
	if !quarantined {
		t.Fatal("containment handle was not retained in process-lifetime quarantine")
	}
	if pin.closeCount() != 0 {
		t.Fatalf("generation pin close count = %d, want 0 when coordinated recovery cannot own the legacy handle", pin.closeCount())
	}
	retainedWorkerGenerationPins.Lock()
	for i, candidate := range retainedWorkerGenerationPins.pins {
		if candidate.closer == pin {
			retainedWorkerGenerationPins.pins = append(retainedWorkerGenerationPins.pins[:i], retainedWorkerGenerationPins.pins[i+1:]...)
			break
		}
	}
	retainedWorkerGenerationPins.Unlock()
	retainedWorkerContainments.Lock()
	for i, item := range retainedWorkerContainments.items {
		if item.item.incidentID == id {
			retainedWorkerContainments.items = append(retainedWorkerContainments.items[:i], retainedWorkerContainments.items[i+1:]...)
			break
		}
	}
	retainedWorkerContainments.Unlock()
}

func TestPoolShutdownRecoversPublishedWorkerContainmentAfterReaping(t *testing.T) {
	pool := newWorkerPool(provider.Spec{Type: "example:published-containment-recovery"}, executor.ProtocolV1, 1, slog.New(slog.DiscardHandler))
	containment := &retryableWorkerContainment{failures: 2}
	socketDir := t.TempDir()
	pool.mu.Lock()
	pool.workers = append(pool.workers, &worker{
		containment: containment,
		socketDir:   socketDir,
		type_:       "example:published-containment-recovery",
		version:     "1.0.0",
		digest:      "sha256:published-containment-recovery",
		logger:      slog.New(slog.DiscardHandler),
	})
	pool.mu.Unlock()

	if err := pool.shutdown(context.Background()); err != nil {
		t.Fatalf("pool shutdown did not recover published worker containment: %v", err)
	}
	containment.mu.Lock()
	attempts := containment.attempts
	containment.mu.Unlock()
	if attempts != 3 {
		t.Fatalf("containment cleanup attempts = %d, want two worker-close failures and one pool-shutdown recovery", attempts)
	}
	pool.mu.Lock()
	retained := len(pool.retainedContainments)
	teardownErr := pool.teardownErr
	pool.mu.Unlock()
	if retained != 0 {
		t.Fatalf("successfully recovered worker containment remains retained: %d", retained)
	}
	if teardownErr != nil {
		t.Fatalf("recoverable worker containment poisoned pool teardown: %v", teardownErr)
	}
	if pool.shutdownErr != nil {
		t.Fatalf("pool shutdown retained recoverable worker containment failure: %v", pool.shutdownErr)
	}
	var recovered bool
	for _, incident := range ProcessCleanupIncidents() {
		if incident.RuntimeType == "example:published-containment-recovery" {
			recovered = incident.State == ProcessCleanupIncidentRecovered &&
				incident.ContainmentClosed && incident.ContainmentAttempts == 3
		}
	}
	if !recovered {
		for _, incident := range ProcessCleanupIncidents() {
			if incident.RuntimeType == "example:published-containment-recovery" {
				t.Errorf("published-worker incident after retry: %+v", incident)
			}
		}
		t.Fatal("published-worker cleanup incident was not recovered after pool containment retry")
	}
}

func TestPublishedWorkerFailedCleanupIncidentTracksContainmentRetry(t *testing.T) {
	wantErr := errors.New("published worker containment remains unavailable")
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:published-cleanup-incident-failure"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin,
	)
	w := &worker{
		process: &os.Process{Pid: 424256},
		wait: func() (*os.ProcessState, error) {
			return nil, errors.New("simulated process wait failure")
		},
		terminateProc: func() error { return nil },
		containment:   failingWorkerContainment{err: wantErr},
		socketDir:     t.TempDir(),
		type_:         "example:published-cleanup-incident-failure",
		version:       "1.0.0",
		digest:        "sha256:published-cleanup-incident-failure",
		logger:        slog.New(slog.DiscardHandler),
	}
	pool.mu.Lock()
	pool.workers = append(pool.workers, w)
	pool.mu.Unlock()

	if err := pool.shutdown(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("pool shutdown error = %v, want containment failure %v", err, wantErr)
	}
	if got := pin.closeCount(); got != 0 {
		t.Fatalf("generation pin close count = %d, want 0 while process and containment remain unconfirmed", got)
	}

	var found bool
	for _, incident := range ProcessCleanupIncidents() {
		if incident.RuntimeType != "example:published-cleanup-incident-failure" {
			continue
		}
		found = true
		if incident.State != ProcessCleanupIncidentFailed || incident.ProcessReaped ||
			incident.ContainmentClosed || incident.ContainmentAttempts < 2 {
			t.Fatalf("published worker failure incident lost unresolved cleanup state: %+v", incident)
		}
		if incident.GenerationPinDescriptorClosed || incident.DescendantsConfirmed {
			t.Fatalf("incident claimed unverified cleanup phases: %+v", incident)
		}
		if !strings.Contains(incident.Error, "simulated process wait failure") ||
			!strings.Contains(incident.Error, wantErr.Error()) {
			t.Fatalf("incident does not preserve process and containment failures: %+v", incident)
		}
	}
	if !found {
		t.Fatal("published worker cleanup failure was not recorded")
	}

	retainedWorkerGenerationPins.Lock()
	for i, retained := range retainedWorkerGenerationPins.pins {
		if retained.closer == pin {
			retainedWorkerGenerationPins.pins = append(retainedWorkerGenerationPins.pins[:i], retainedWorkerGenerationPins.pins[i+1:]...)
			break
		}
	}
	retainedWorkerGenerationPins.Unlock()
}

func TestWorkerShutdownAcceptsReapedProcessAfterTerminationRequestFailure(t *testing.T) {
	cmd := exec.Command(fixtures.envProbe)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start short-lived worker: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("wait for short-lived worker: %v", err)
	}
	if cmd.ProcessState == nil {
		t.Fatal("fixture process has no exit status")
	}

	worker := &worker{
		process: cmd.Process,
		wait: func() (*os.ProcessState, error) {
			return cmd.ProcessState, nil
		},
		terminateProc: func() error {
			return errors.New("simulated termination request failure")
		},
		socketDir: t.TempDir(),
		logger:    slog.New(slog.DiscardHandler),
	}
	if err := worker.shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown rejected an independently reaped process: %v", err)
	}
}

func TestWorkerShutdownRecoversTransientAuthoritativeContainmentFailure(t *testing.T) {
	pool := newWorkerPool(provider.Spec{Type: "example:published-containment"}, executor.ProtocolV1, 1, slog.New(slog.DiscardHandler))
	containment := &retryableWorkerContainment{}
	pool.mu.Lock()
	pool.workers = append(pool.workers, &worker{
		containment: containment,
		logger:      slog.New(slog.DiscardHandler),
	})
	pool.mu.Unlock()

	pool.shutdownWorkers(context.Background())

	containment.mu.Lock()
	attempts := containment.attempts
	containment.mu.Unlock()
	if attempts != 2 {
		t.Fatalf("containment cleanup attempts = %d, want one bounded retry", attempts)
	}
	if pool.shutdownErr != nil {
		t.Fatalf("shutdown retained a transient containment error after successful authoritative retry: %v", pool.shutdownErr)
	}
	pool.mu.Lock()
	retained := len(pool.retainedContainments)
	pool.mu.Unlock()
	if retained != 0 {
		t.Fatalf("successfully retried containment remains retained: %d", retained)
	}
}

func TestCloseWorkerContainmentWithRetryHonorsCancelledContext(t *testing.T) {
	containment := &retryableWorkerContainment{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := closeWorkerContainmentWithRetry(ctx, containment)
	if err == nil {
		t.Fatal("cancelled containment cleanup unexpectedly succeeded")
	}
	containment.mu.Lock()
	attempts := containment.attempts
	containment.mu.Unlock()
	if attempts != 1 {
		t.Fatalf("containment cleanup attempts = %d, want one attempt when caller context is cancelled", attempts)
	}
}

func TestPoolShutdownRetriesRetainedWorkerContainment(t *testing.T) {
	pool := newWorkerPool(provider.Spec{Type: "example:retained-containment"}, executor.ProtocolV1, 1, slog.New(slog.DiscardHandler))
	containment := &retryableRetainedWorkerContainment{failures: 1}
	if err := containment.Close(); err == nil {
		t.Fatal("initial containment cleanup unexpectedly succeeded")
	}
	pool.retainWorkerContainment(containment)
	pool.recordTeardownFailure(errors.New("startup rollback could not confirm containment cleanup"))
	pool.shutdownWorkers(context.Background())
	containment.mu.Lock()
	attempts := containment.attempts
	containment.mu.Unlock()
	if attempts != 2 {
		t.Fatalf("containment cleanup attempts = %d, want initial failure plus one shutdown retry", attempts)
	}
	if pool.shutdownErr == nil {
		t.Fatal("shutdown discarded the original startup rollback failure")
	}
	pool.mu.Lock()
	retained := len(pool.retainedContainments)
	pool.mu.Unlock()
	if retained != 0 {
		t.Fatalf("successfully reclaimed containment remains retained: %d", retained)
	}
}

type retryableRetainedWorkerContainment struct {
	mu       sync.Mutex
	attempts int
	failures int
}

func (c *retryableRetainedWorkerContainment) Close() error {
	return c.CloseContext(context.Background())
}

func (c *retryableRetainedWorkerContainment) CloseContext(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.attempts++
	if c.attempts <= c.failures {
		return fmt.Errorf("simulated containment cleanup failure %d", c.attempts)
	}
	return nil
}

func TestPoolShutdownRetriesRetainedContextAwareContainment(t *testing.T) {
	pool := newWorkerPool(provider.Spec{Type: "example:retained-context-containment"}, executor.ProtocolV1, 1, slog.New(slog.DiscardHandler))
	containment := &retryableRetainedWorkerContainment{failures: 2}
	if err := containment.CloseContext(context.Background()); err == nil {
		t.Fatal("initial containment cleanup unexpectedly succeeded")
	}
	pool.retainWorkerContainment(containment)
	pool.recordTeardownFailure(errors.New("startup rollback could not confirm containment cleanup"))

	pool.shutdownWorkers(context.Background())

	containment.mu.Lock()
	attempts := containment.attempts
	containment.mu.Unlock()
	if attempts != 3 {
		t.Fatalf("containment cleanup attempts = %d, want initial failure, failed shutdown attempt, and successful shutdown retry", attempts)
	}
	pool.mu.Lock()
	retained := len(pool.retainedContainments)
	pool.mu.Unlock()
	if retained != 0 {
		t.Fatalf("successfully reclaimed containment remains retained: %d", retained)
	}
	if pool.shutdownErr == nil {
		t.Fatal("shutdown discarded the original startup rollback uncertainty")
	}
}

func TestRollbackStartedWorkerKillsReapsAndRemovesStartupArtifacts(t *testing.T) {
	pool := newWorkerPool(
		provider.Spec{Type: "example:launch-rollback", Version: "1.0.0", Entrypoint: fixtures.stubborn},
		executor.ProtocolV1,
		1,
		slog.New(slog.DiscardHandler),
	)
	socketDir := t.TempDir()
	readyFile := filepath.Join(socketDir, "ready")
	cmd := exec.CommandContext(context.Background(), fixtures.stubborn)
	configureProcessCommand(cmd)
	cmd.Env = append(pool.workerEnv(), executor.EnvReady+"="+readyFile)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start stubborn worker fixture: %v", err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil && cmd.Process != nil {
			_ = killProcessTree(cmd.Process)
			_ = cmd.Wait()
		}
	})
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stubborn worker did not become ready")
		}
		time.Sleep(10 * time.Millisecond)
	}

	containment := &retryableWorkerContainment{failures: 2}
	rollbackErr := pool.rollbackStartedWorker(cmd, func() {}, nil, containment, socketDir)
	if rollbackErr == nil {
		t.Fatal("rollback unexpectedly hid persistent initial containment failures")
	}
	if cmd.ProcessState == nil {
		t.Fatal("rollback returned without reaping the worker process")
	}
	if _, err := os.Stat(socketDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("startup socket directory remains after rollback: %v", err)
	}

	// Startup rollback has independently confirmed process reaping and
	// reclaimed all non-containment resources. Pool retirement owns the
	// retained authoritative handle and can clear this recoverable failure
	// only after its final cleanup attempt succeeds.
	if err := pool.shutdown(context.Background()); err != nil {
		t.Fatalf("pool shutdown did not recover retained containment: %v", err)
	}
	containment.mu.Lock()
	containmentAttempts := containment.attempts
	containment.mu.Unlock()
	if containmentAttempts != 3 {
		t.Fatalf("containment cleanup attempts = %d, want two rollback failures and one shutdown recovery", containmentAttempts)
	}
	pool.mu.Lock()
	teardownErr := pool.teardownErr
	retainedContainments := len(pool.retainedContainments)
	pool.mu.Unlock()
	if teardownErr != nil {
		t.Fatalf("successful authoritative recovery left permanent teardown error: %v", teardownErr)
	}
	if retainedContainments != 0 {
		t.Fatalf("successfully cleaned containment remains retained: %d", retainedContainments)
	}
	if pool.shutdownErr != nil {
		t.Fatalf("pool shutdown retained recoverable containment failure: %v", pool.shutdownErr)
	}
}

func TestCleanupUnstartedWorkerReleasesTransferredPinAndSocketDirectory(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	pool := newWorkerPool(provider.Spec{Type: "example:launch-rollback"}, executor.ProtocolV1, 1, logger)
	socketDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(socketDir, "partial"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	pinPath := filepath.Join(t.TempDir(), "pin")
	pin, err := os.Create(pinPath)
	if err != nil {
		t.Fatal(err)
	}
	cancelled := false
	cleanupErr := pool.cleanupUnstartedWorker(socketDir, func() { cancelled = true }, pin)
	if cleanupErr != nil {
		t.Fatalf("cleanupUnstartedWorker: %v", cleanupErr)
	}
	if !cancelled {
		t.Fatal("process lifetime context was not cancelled")
	}
	if _, err := os.Stat(socketDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket directory still exists: %v", err)
	}
	if _, err := pin.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("transferred pin descriptor remains open: %v", err)
	}
	pool.mu.Lock()
	teardownErr := pool.teardownErr
	pool.mu.Unlock()
	if teardownErr != nil {
		t.Fatalf("successful rollback recorded teardown failure: %v", teardownErr)
	}
}

func TestProviderCloseCancelsCooperativePinAcquisition(t *testing.T) {
	root := t.TempDir()
	entrypoint := filepath.Join(root, "runtime")
	if err := os.WriteFile(entrypoint, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	spec := provider.Spec{
		Type: "example:cancellable-pin-acquisition", Version: "1.0.0", Digest: "sha256:cancellable-pin",
		Protocol: executor.ProtocolV1, Entrypoint: entrypoint, RootDir: root,
		AcquireGenerationPin: func(ctx context.Context) (io.Closer, error) {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	r := New(slog.New(slog.DiscardHandler))
	startDone := make(chan error, 1)
	go func() {
		_, err := r.Start(context.Background(), spec)
		startDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("Start did not enter generation-pin acquisition")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- r.Close(context.Background()) }()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Provider.Close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Provider.Close did not cancel and join pin acquisition")
	}
	if err := <-startDone; err == nil || !strings.Contains(err.Error(), "provider is closed") {
		t.Fatalf("Start after Provider.Close cancellation = %v, want provider-closed error", err)
	}
}

func TestProviderCloseDoesNotWaitOnGenerationPinAcquisitionUnderProviderLock(t *testing.T) {
	root := t.TempDir()
	entrypoint := filepath.Join(root, "runtime")
	if err := os.WriteFile(entrypoint, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	pin := &countingGenerationPin{}
	spec := provider.Spec{
		Type: "example:blocked-pin-acquisition", Version: "1.0.0", Digest: "sha256:blocked-pin",
		Protocol: executor.ProtocolV1, Entrypoint: entrypoint, RootDir: root,
		AcquireGenerationPin: func(context.Context) (io.Closer, error) {
			close(entered)
			// Model an acquisition backend that cannot abort once its
			// cross-process lock operation has begun. Close must still join
			// it and release any pin it eventually returns.
			<-release
			return pin, nil
		},
	}
	r := New(slog.New(slog.DiscardHandler))
	startDone := make(chan error, 1)
	go func() {
		_, err := r.Start(context.Background(), spec)
		startDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("Start did not enter generation-pin acquisition")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := r.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close while pin acquisition is blocked = %v, want caller deadline", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("Close blocked on generation-pin acquisition for %s", elapsed)
	}

	close(release)
	if err := <-startDone; err == nil || !strings.Contains(err.Error(), "provider is closed") {
		t.Fatalf("Start after provider closure = %v, want provider-closed error", err)
	}
	if got := pin.closeCount(); got != 1 {
		t.Fatalf("late-acquired generation pin close count = %d, want 1", got)
	}
	if err := r.Close(context.Background()); err != nil {
		t.Fatalf("final Close after startup reservation resolved: %v", err)
	}
	r.mu.RLock()
	poolCount := len(r.pools)
	creationCount := len(r.creating)
	r.mu.RUnlock()
	if poolCount != 0 || creationCount != 0 {
		t.Fatalf("provider retained %d pools and %d creation reservations after Close", poolCount, creationCount)
	}
}

func TestProviderCloseRejectsSubsequentStarts(t *testing.T) {
	specs := []provider.Spec{
		newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, 1),
		newSpec("example:echo", fixtures.echoNative, executor.ProtocolJSONV1, 0),
	}
	for _, spec := range specs {
		t.Run(spec.Protocol, func(t *testing.T) {
			rt := New(nil)
			if err := rt.Close(context.Background()); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if _, err := rt.Start(context.Background(), spec); err == nil || !strings.Contains(err.Error(), "provider is closed") {
				t.Fatalf("Start after provider Close error = %v, want provider-closed error", err)
			}
			if err := rt.Close(context.Background()); err != nil {
				t.Fatalf("repeated Close: %v", err)
			}
		})
	}
}

func TestProviderCloseRejectsStartAndJoinsConcurrentClose(t *testing.T) {
	rt := New(nil)
	spec := newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, 1)
	instance, err := rt.Start(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	pool := poolForTest(t, instance)

	originalOnShutdown := pool.onShutdown
	shutdownEntered := make(chan struct{})
	releaseShutdown := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseShutdown) }) }
	defer release()
	pool.onShutdown = func() {
		close(shutdownEntered)
		<-releaseShutdown
		if originalOnShutdown != nil {
			originalOnShutdown()
		}
	}

	firstClose := make(chan error, 1)
	go func() { firstClose <- rt.Close(context.Background()) }()
	select {
	case <-shutdownEntered:
	case <-time.After(time.Second):
		t.Fatal("provider Close did not reach pool shutdown")
	}

	if _, err := rt.Start(context.Background(), spec); err == nil || !strings.Contains(err.Error(), "provider is closed") {
		t.Fatalf("Start during provider shutdown error = %v, want provider-closed error", err)
	}

	// A caller can abandon its own wait without changing the first shutdown.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := rt.Close(cancelledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Close with cancelled join context = %v, want context.Canceled", err)
	}

	secondClose := make(chan error, 1)
	go func() { secondClose <- rt.Close(context.Background()) }()
	select {
	case err := <-secondClose:
		t.Fatalf("concurrent Close returned before the first shutdown completed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	release()
	for name, done := range map[string]<-chan error{
		"first Close":  firstClose,
		"second Close": secondClose,
	} {
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
		case <-time.After(time.Second):
			t.Errorf("%s did not return after pool shutdown completed", name)
		}
	}

	if err := instance.Close(context.Background()); err != nil {
		t.Fatalf("instance Close after provider Close: %v", err)
	}
}

// TestStartWaitsForPoolRetirementBeforeReplacement covers the window between a
// pool closing admission and completing deregistration/teardown. A replacement
// must not overlap the old generation's worker or containment lifetime.
func TestStartWaitsForPoolRetirementBeforeReplacement(t *testing.T) {
	rt := New(nil)
	defer func() { _ = rt.Close(context.Background()) }()

	spec := newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, 1)
	var pinAcquisitions atomic.Int32
	spec.AcquireGenerationPin = func(context.Context) (io.Closer, error) {
		pinAcquisitions.Add(1)
		return &countingGenerationPin{}, nil
	}
	first, err := rt.Start(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	oldPool := poolForTest(t, first)

	originalOnShutdown := oldPool.onShutdown
	shutdownEntered := make(chan struct{})
	releaseShutdown := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseShutdown) }) }
	defer release()
	oldPool.onShutdown = func() {
		close(shutdownEntered)
		<-releaseShutdown
		if originalOnShutdown != nil {
			originalOnShutdown()
		}
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- first.Close(context.Background()) }()
	<-shutdownEntered

	startCtx := &doneSignalContext{Context: context.Background(), doneCalled: make(chan struct{})}
	startDone := make(chan struct {
		instance provider.Instance
		err      error
	}, 1)
	go func() {
		instance, startErr := rt.Start(startCtx, spec)
		startDone <- struct {
			instance provider.Instance
			err      error
		}{instance: instance, err: startErr}
	}()
	select {
	case <-startCtx.doneCalled:
	case <-time.After(time.Second):
		t.Fatal("replacement Start did not reach the pool-retirement wait")
	}

	// The retiring identity remains reserved until worker/containment teardown
	// completes. In particular, Start must not acquire a second generation pin
	// or launch an overlapping worker while the old callback is blocked.
	select {
	case result := <-startDone:
		if result.instance != nil {
			_ = result.instance.Close(context.Background())
		}
		t.Fatalf("Start returned before old pool retirement completed: %v", result.err)
	default:
	}
	if got := pinAcquisitions.Load(); got != 1 {
		t.Fatalf("generation-pin acquisitions while old pool was retiring = %d, want 1", got)
	}

	release()
	if err := <-closeDone; err != nil {
		t.Fatalf("closing old pool: %v", err)
	}
	result := <-startDone
	if result.err != nil {
		t.Fatalf("Start after old pool retirement: %v", result.err)
	}
	second := result.instance
	if got := pinAcquisitions.Load(); got != 2 {
		t.Fatalf("generation-pin acquisitions after old retirement = %d, want 2", got)
	}
	newPool := poolForTest(t, second)
	if newPool == oldPool {
		t.Fatal("Start returned the pool whose final holder had begun shutdown")
	}

	third, err := rt.Start(context.Background(), spec)
	if err != nil {
		t.Fatalf("Start after replacement publication: %v", err)
	}
	if got := poolForTest(t, third); got != newPool {
		t.Fatal("old shutdown callback removed or replaced the newer pool")
	}
	if err := second.Close(context.Background()); err != nil {
		t.Fatalf("close second holder: %v", err)
	}
	if err := third.Close(context.Background()); err != nil {
		t.Fatalf("close third holder: %v", err)
	}
}

// TestPoolShutdownWaitsForReservedWorkerStarts proves teardown joins every
// worker launch admitted before shutdown closed the pool to new reservations.
func TestPoolShutdownWaitsForReservedWorkerStarts(t *testing.T) {
	p := newWorkerPool(provider.Spec{Type: "example:reserved"}, executor.ProtocolV1, 1, slog.New(slog.DiscardHandler))
	if !p.reserveSlot() {
		t.Fatal("reserveSlot() = false, want one reserved worker start")
	}

	shutdownEntered := make(chan struct{})
	p.onShutdown = func() { close(shutdownEntered) }
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- p.shutdown(context.Background()) }()
	<-shutdownEntered

	select {
	case err := <-shutdownDone:
		t.Fatalf("shutdown returned before the reserved start completed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	p.releaseSlot()
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("shutdown: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown did not continue after the reserved start released its slot")
	}
	if got := p.reserved; got != 0 {
		t.Fatalf("reserved after shutdown = %d, want 0", got)
	}
}

func waitForDelayedWorkerStart(t *testing.T, root string) {
	t.Helper()
	marker := filepath.Join(root, "worker-started.marker")
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(marker); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("delayed worker did not publish its startup marker")
}

func TestPoolShutdownCancelsPendingWorkerStartup(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	root := t.TempDir()
	spec := provider.Spec{
		Type:       "example:delayed-ready",
		Version:    "1.0.0",
		Protocol:   executor.ProtocolV1,
		Entrypoint: fixtures.delayedReady,
		RootDir:    root,
	}
	pool := newWorkerPool(spec, executor.ProtocolV1, 1, logger)
	// Ensure a failed assertion still releases the delayed child process.
	defer func() {
		pool.cancelLifetime()
		_ = pool.shutdown(context.Background())
	}()

	startDone := make(chan error, 1)
	go func() {
		_, err := pool.leaseWorker(context.Background())
		startDone <- err
	}()

	waitForDelayedWorkerStart(t, root)

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- pool.shutdown(context.Background()) }()
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("pool shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pool shutdown waited for the worker startup timeout instead of cancelling the start")
	}

	select {
	case err := <-startDone:
		if err == nil {
			t.Fatal("leaseWorker unexpectedly succeeded without a ready signal")
		}
	case <-time.After(time.Second):
		t.Fatal("worker startup did not return after pool shutdown")
	}
}

// TestWorkerStartupRequestCancellationReleasesReservation proves cancellation
// of the request that triggered startup reaps its child and releases the
// reserved slot without closing the shared worker pool.
func TestWorkerStartupRequestCancellationReleasesReservation(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	root := t.TempDir()
	spec := provider.Spec{
		Type:       "example:delayed-ready",
		Version:    "1.0.0",
		Protocol:   executor.ProtocolV1,
		Entrypoint: fixtures.delayedReady,
		RootDir:    root,
	}
	pool := newWorkerPool(spec, executor.ProtocolV1, 1, logger)
	defer func() { _ = pool.shutdown(context.Background()) }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startDone := make(chan error, 1)
	go func() {
		_, err := pool.leaseWorker(ctx)
		startDone <- err
	}()

	waitForDelayedWorkerStart(t, root)
	cancel()

	select {
	case err := <-startDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("leaseWorker error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("worker startup did not stop after its initiating request was cancelled")
	}

	pool.mu.Lock()
	reserved := pool.reserved
	workers := len(pool.workers)
	closed := pool.closed
	pool.mu.Unlock()
	if reserved != 0 {
		t.Errorf("reserved worker slots = %d after cancelled startup, want 0", reserved)
	}
	if workers != 0 {
		t.Errorf("registered workers = %d after cancelled startup, want 0", workers)
	}
	if closed {
		t.Error("request cancellation closed the shared worker pool")
	}
}

func TestPoolShutdownRejectsIdleWorkers(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	pool := newWorkerPool(provider.Spec{Type: "example:idle"}, executor.ProtocolV1, 1, logger)
	worker := &worker{socketDir: t.TempDir(), logger: logger}
	worker.healthy.Store(true)

	pool.mu.Lock()
	pool.workers = append(pool.workers, worker)
	pool.available <- worker
	pool.mu.Unlock()

	if err := pool.shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := pool.leaseWorker(ctx); err == nil {
		t.Fatal("leaseWorker succeeded after pool shutdown")
	} else if !strings.Contains(err.Error(), "pool is closed") {
		t.Fatalf("leaseWorker error = %v, want immediate closed-pool error", err)
	}
}

func TestPoolShutdownWakesCapacityWaiters(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	pool := newWorkerPool(provider.Spec{Type: "example:waiter"}, executor.ProtocolV1, 1, logger)
	worker := &worker{socketDir: t.TempDir(), logger: logger}
	worker.healthy.Store(true)

	// Occupy the sole worker slot without making the worker available.
	pool.mu.Lock()
	pool.workers = append(pool.workers, worker)
	pool.mu.Unlock()

	ctx := &doneSignalContext{
		Context:    context.Background(),
		doneCalled: make(chan struct{}),
	}
	leaseDone := make(chan error, 1)
	go func() {
		_, err := pool.leaseWorker(ctx)
		leaseDone <- err
	}()

	select {
	case <-ctx.doneCalled:
	case <-time.After(time.Second):
		t.Fatal("leaseWorker did not enter its capacity wait")
	}

	if err := pool.shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	select {
	case err := <-leaseDone:
		if err == nil || !strings.Contains(err.Error(), "pool is closed") {
			t.Fatalf("waiting lease error = %v, want pool closed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown did not wake the request waiting for worker capacity")
	}
}

// TestPoolNeverExceedsMaxWorkers is a regression test for the capacity
// check-then-act defect: the pool used to read len(workers) < maxWorkers, drop
// the lock, and only then start a worker, so concurrent leasers could each
// observe spare capacity and collectively oversubscribe the pool.
func TestPoolNeverExceedsMaxWorkers(t *testing.T) {
	const (
		maxWorkers  = 2
		concurrency = 12
		iterations  = 4
	)

	rt := New(nil)
	defer func() { _ = rt.Close(context.Background()) }()

	inst, err := rt.Start(context.Background(), newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, maxWorkers))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = inst.Close(context.Background()) }()

	pool := poolForTest(t, inst)

	var (
		mu      sync.Mutex
		highest int
		wg      sync.WaitGroup
	)
	errs := make(chan error, concurrency)

	for g := 0; g < concurrency; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				if _, err := inst.Execute(context.Background(), &executor.Request{Params: map[string]any{"value": "hi"}}); err != nil {
					errs <- fmt.Errorf("Execute: %w", err)
					return
				}
				mu.Lock()
				if n := pool.workerCount(); n > highest {
					highest = n
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Error(err)
	}

	if highest > maxWorkers {
		t.Errorf("pool grew to %d workers, exceeding maxWorkers=%d", highest, maxWorkers)
	}
	if highest == 0 {
		t.Error("pool reported zero workers; the concurrency test did not exercise the pool")
	}
}

// TestWorkerEnvIsAllowlisted verifies that executor child processes
// do not inherit the daemon's full environment. External executors
// are untrusted code, so handing them os.Environ() would leak whatever ambient
// secrets the daemon happens to hold.
// TestDiscardingAWorkerKeepsAnotherWorkersReservation is a regression test for
// a slot-accounting defect in discardWorker. Discarding a live worker used to
// decrement the reserved count as well, which freed the slot belonging to a
// worker that was still starting. Two further leasers could then each claim the
// same capacity, and the pool ran more processes than maxWorkers allowed.
func TestDiscardingAWorkerKeepsAnotherWorkersReservation(t *testing.T) {
	const maxWorkers = 2
	logger := slog.New(slog.DiscardHandler)
	p := newWorkerPool(provider.Spec{}, "v1", maxWorkers, logger)

	live := &worker{logger: logger}
	p.mu.Lock()
	p.workers = append(p.workers, live)
	p.mu.Unlock()

	// A second request claims the last slot and begins starting its worker.
	if !p.reserveSlot() {
		t.Fatal("reserveSlot() = false with one live worker and one free slot, want true")
	}

	// The live worker is discarded while that start is still in flight.
	p.discardWorker(live)

	if got := p.reserved; got != 1 {
		t.Fatalf("reserved = %d after discarding a live worker, want 1: the reservation belongs to the worker still starting, not to the one removed", got)
	}
}

// TestPoolRefusesMoreCapacityThanMaxWorkersWhileOthersStart is the observable
// consequence of the accounting defect above: with the reservation wrongly
// released, the pool handed out one slot more than it had.
func TestPoolRefusesMoreCapacityThanMaxWorkersWhileOthersStart(t *testing.T) {
	const maxWorkers = 2
	logger := slog.New(slog.DiscardHandler)
	p := newWorkerPool(provider.Spec{}, "v1", maxWorkers, logger)

	live := &worker{logger: logger}
	p.mu.Lock()
	p.workers = append(p.workers, live)
	p.mu.Unlock()

	if !p.reserveSlot() {
		t.Fatal("first reserveSlot() = false, want true")
	}
	p.discardWorker(live)

	first := p.reserveSlot()
	second := p.reserveSlot()
	if first && second {
		t.Errorf("the pool claimed %d extra slots on top of one already reserved, exceeding maxWorkers=%d", 2, maxWorkers)
	}

	p.mu.Lock()
	inUse := len(p.workers) + p.reserved
	p.mu.Unlock()
	if inUse > maxWorkers {
		t.Errorf("len(workers)+reserved = %d, exceeds maxWorkers = %d", inUse, maxWorkers)
	}
}

func TestWorkerEnvIsAllowlisted(t *testing.T) {
	t.Setenv("XIRON_TEST_SECRET", "must-not-be-inherited")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "must-not-be-inherited")

	pool := newWorkerPool(
		provider.Spec{Type: "example:echo", Version: "1.0.0"},
		executor.ProtocolV1,
		1,
		slog.Default(),
	)

	env := pool.workerEnv()

	for _, entry := range env {
		key, _, _ := strings.Cut(entry, "=")
		switch key {
		case "XIRON_TEST_SECRET", "AWS_SECRET_ACCESS_KEY":
			t.Errorf("worker environment leaked %s", key)
		}
	}

	// PATH is allowlisted and must be forwarded, or a executor cannot
	// resolve its own interpreter or loader.
	if !slices.ContainsFunc(env, func(e string) bool { return strings.HasPrefix(e, "PATH=") }) {
		t.Error("worker environment is missing PATH")
	}
}

type gracefulShutdownClient struct {
	v1.ExecutorServiceClient
	onShutdown func()
}

func (c gracefulShutdownClient) Shutdown(context.Context, *v1.ShutdownRequest, ...grpc.CallOption) (*v1.ShutdownResponse, error) {
	if c.onShutdown != nil {
		c.onShutdown()
	}
	return &v1.ShutdownResponse{}, nil
}

func TestWorkerShutdownWaitsForGracefulExitBeforeTermination(t *testing.T) {
	gracefulExit := make(chan struct{})
	waitFinished := make(chan struct{})
	cancelled := make(chan struct{})
	forcedTermination := make(chan struct{}, 1)
	w := &worker{
		process: &os.Process{Pid: 12345},
		wait: func() (*os.ProcessState, error) {
			<-gracefulExit
			close(waitFinished)
			return &os.ProcessState{}, nil
		},
		client:        gracefulShutdownClient{onShutdown: func() { close(gracefulExit) }},
		cancelProc:    func() { close(cancelled) },
		terminateProc: func() error { forcedTermination <- struct{}{}; return nil },
		socketDir:     t.TempDir(),
		logger:        slog.New(slog.DiscardHandler),
	}
	if err := w.shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	select {
	case <-waitFinished:
	default:
		t.Fatal("shutdown returned before graceful process wait completed")
	}
	select {
	case <-cancelled:
	default:
		t.Fatal("process context was not released after wait completed")
	}
	select {
	case <-forcedTermination:
		t.Fatal("forced termination ran despite graceful worker exit")
	default:
	}
}

// TestShutdownIsBoundedWhenWorkerRefusesToExit is a regression test for a
// shutdown hang. A worker process that ignores the graceful stop can only be
// reclaimed by the forced-kill path. Shutdown must still complete in bounded
// time, and must not leave the child process behind.
//
// It also verifies that a non-zero process exit is delivered through the
// wait-result channel and does not leave shutdown blocked after forced termination.
func TestShutdownIsBoundedWhenWorkerRefusesToExit(t *testing.T) {
	pool := newWorkerPool(
		provider.Spec{Type: "example:stubborn", Version: "1.0.0", Entrypoint: fixtures.stubborn},
		executor.ProtocolV1,
		1,
		slog.Default(),
	)

	// The fixture signals readiness but never serves the executor
	// protocol, so the pool handshake would never complete. Spawn the process
	// exactly as startWorker does and stop before the handshake: the behaviour
	// under test is shutdown, not the protocol.
	socketDir := t.TempDir()
	readyFile := filepath.Join(socketDir, "ready")

	processCtx, stopProcess := context.WithCancel(context.Background())
	cmd := exec.CommandContext(processCtx, fixtures.stubborn)
	configureProcessCommand(cmd)
	cmd.Env = append(pool.workerEnv(),
		"XIRON_EXECUTOR_READY="+readyFile,
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start stubborn process: %v", err)
	}

	// Wait for the child to signal readiness, so we are killing a live process
	// rather than racing an exit.
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			t.Fatal("stubborn process never signalled readiness")
		}
		time.Sleep(10 * time.Millisecond)
	}

	w := &worker{
		process: cmd.Process,
		wait: func() (*os.ProcessState, error) {
			err := cmd.Wait()
			return cmd.ProcessState, err
		},
		cancelProc:    stopProcess,
		terminateProc: cmd.Cancel,
		socketDir:     socketDir,
		readyFile:     readyFile,
		type_:         "example:stubborn",
		version:       "1.0.0",
		logger:        slog.Default(),
	}

	start := time.Now()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := w.shutdown(shutdownCtx); err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("shutdown: %v", err)
	}
	elapsed := time.Since(start)

	// shutdown waits defaultShutdownTimeout, then kills. Allow slack for a
	// loaded machine, but it must terminate rather than hang.
	if max := 2*defaultShutdownTimeout + 20*time.Second; elapsed > max {
		t.Fatalf("shutdown took %v, exceeding %v: shutdown is not bounded", elapsed, max)
	}
	t.Logf("shutdown reclaimed a refusing worker in %v", elapsed)

	// The child must actually be gone. shutdown's wait goroutine already reaped
	// it, so re-waiting reports that the pid was collected rather than a live
	// process. Either a collected child or a killed-and-reaped one is a pass;
	// a still-running child is not.
	if state, err := cmd.Process.Wait(); err == nil {
		if state != nil && state.Exited() && state.ExitCode() == 0 {
			t.Error("stubborn process exited 0; expected the forced-kill path to terminate it")
		}
	} else if !errors.Is(err, os.ErrProcessDone) && !strings.Contains(err.Error(), "no child processes") {
		t.Fatalf("unexpected error re-checking child process: %v", err)
	}
}

// TestRestartAfterFullReleaseGetsFreshPool is a regression test for a stale
// pool left in the backend's index. When the last holder releases a pool, the
// pool is torn down. If it stayed reachable by executor identity, the
// next Start would hand back a closed pool with no workers, and every execution
// would fail instead of starting fresh capacity.
//
// Restarting an instance is an ordinary operation, so this path must recover.
func TestRestartAfterFullReleaseGetsFreshPool(t *testing.T) {
	rt := New(nil)
	defer func() { _ = rt.Close(context.Background()) }()

	spec := newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, 1)

	first, err := rt.Start(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	firstPool := poolForTest(t, first)

	if _, err := first.Execute(context.Background(), &executor.Request{Params: map[string]any{"value": "first"}}); err != nil {
		t.Fatalf("first Execute: %v", err)
	}
	if got := firstPool.workerCount(); got != 1 {
		t.Fatalf("pool has %d workers, want 1", got)
	}

	// Release the only holder; the pool is now torn down.
	if err := first.Close(context.Background()); err != nil {
		t.Fatalf("closing instance: %v", err)
	}

	// Restarting must yield a working pool, not the closed one.
	second, err := rt.Start(context.Background(), spec)
	if err != nil {
		t.Fatalf("restarting: %v", err)
	}
	secondPool := poolForTest(t, second)

	if secondPool == firstPool {
		t.Fatal("restart returned the already-closed pool; it was never deregistered")
	}

	resp, err := second.Execute(context.Background(), &executor.Request{Params: map[string]any{"value": "second"}})
	if err != nil {
		t.Fatalf("Execute after restart: %v", err)
	}
	if resp.Result["value"] != "second" {
		t.Errorf("value = %v, want second", resp.Result["value"])
	}
	if err := second.Close(context.Background()); err != nil {
		t.Fatalf("closing restarted instance: %v", err)
	}
}

// TestIsAbortedCall pins how the pool tells an aborted invocation apart from a
// capability that answered with an error.
//
// The distinction decides whether a worker may be reused, and it cannot rely on
// the caller's context alone: gRPC returns its own cancellation status as soon
// as its deadline timer fires, which can precede ctx.Err() becoming observable.
// Reproducing that interleaving needs process timing and is covered separately by
// TestGRPCWorkerPoolDiscardsWorkerAfterAbortedInvocation; this test fixes the
// classification itself so a regression is caught without that timing.
func TestIsAbortedCall(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "no error", err: nil, want: false},
		{name: "capability answered with an error", err: errors.New("capability returned an error"), want: false},
		{name: "invalid argument", err: status.Error(codes.InvalidArgument, "missing params"), want: false},
		{name: "internal transport failure", err: status.Error(codes.Internal, "connection reset"), want: false},
		{name: "cancelled status", err: status.Error(codes.Canceled, "context canceled"), want: true},
		{name: "deadline status", err: status.Error(codes.DeadlineExceeded, "context deadline exceeded"), want: true},
		{name: "context cancellation", err: context.Canceled, want: true},
		{name: "context deadline", err: context.DeadlineExceeded, want: true},
		{
			name: "deadline status wrapped by the worker",
			// The exact shape worker.execute produces, and the shape that let a
			// busy worker be returned to the pool while ctx.Err() was still nil.
			err:  fmt.Errorf("execute via gRPC: %w", status.Error(codes.DeadlineExceeded, "stream terminated by RST_STREAM with error code: CANCEL")),
			want: true,
		},
		{
			name: "cancellation wrapped by the worker",
			err:  fmt.Errorf("execute via gRPC: %w", status.Error(codes.Canceled, "context canceled")),
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isAbortedCall(tt.err); got != tt.want {
				t.Errorf("isAbortedCall(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// A version is not an immutable artifact identity: replacement can publish a
// different digest under the same logical type and version. Those generations
// must never share a worker pool or a process executing the other entrypoint.
func TestWorkerPoolsAreIsolatedByGenerationDigest(t *testing.T) {
	rt := New(nil)
	defer rt.Close(context.Background())

	firstSpec := newSpec("example:grpc-echo", fixtures.grpcEcho, executor.ProtocolV1, 1)
	firstSpec.Digest = "sha256:aaaaaaaa"
	secondSpec := firstSpec
	secondSpec.Digest = "sha256:bbbbbbbb"

	first, err := rt.Start(context.Background(), firstSpec)
	if err != nil {
		t.Fatalf("start first generation: %v", err)
	}
	second, err := rt.Start(context.Background(), secondSpec)
	if err != nil {
		t.Fatalf("start second generation: %v", err)
	}
	firstPool := poolForTest(t, first)
	secondPool := poolForTest(t, second)
	if firstPool == secondPool {
		t.Fatal("different generation digests shared one worker pool")
	}
	if firstPool.digest != firstSpec.Digest || secondPool.digest != secondSpec.Digest {
		t.Fatalf("pool digests = %q and %q, want %q and %q", firstPool.digest, secondPool.digest, firstSpec.Digest, secondSpec.Digest)
	}
	if err := first.Close(context.Background()); err != nil {
		t.Fatalf("close first generation pool: %v", err)
	}
	if err := second.Close(context.Background()); err != nil {
		t.Fatalf("close second generation pool: %v", err)
	}
}

func TestAwaitWorkerExitReturnsWhenProcessNeverReaps(t *testing.T) {
	terminated := make(chan struct{})
	started := time.Now()
	result, err := awaitWorkerExit(context.Background(), make(chan workerWaitResult), 20*time.Millisecond, func() error {
		close(terminated)
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "after forced termination") {
		t.Fatalf("awaitWorkerExit error = %v, want bounded forced-termination timeout", err)
	}
	if result.state != nil || result.err != nil {
		t.Fatalf("awaitWorkerExit result = %+v, want empty result on timeout", result)
	}
	select {
	case <-terminated:
	default:
		t.Fatal("worker termination was not attempted after graceful timeout")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("awaitWorkerExit took %s, want bounded return", elapsed)
	}
}

// TestAwaitWorkerExitStartsPostTerminationBudgetAfterKillCompletes verifies
// that a slow OS termination call does not consume the bounded wait window
// used to confirm process exit.
func TestAwaitWorkerExitStartsPostTerminationBudgetAfterKillCompletes(t *testing.T) {
	const timeout = 30 * time.Millisecond
	done := make(chan workerWaitResult, 1)
	terminationStarted := make(chan struct{})
	started := time.Now()

	result, err := awaitWorkerExit(context.Background(), done, timeout, func() error {
		close(terminationStarted)
		// Simulate a process-tree termination call that itself takes longer
		// than the graceful-exit budget.
		time.Sleep(2 * timeout)
		go func() {
			time.Sleep(timeout / 2)
			done <- workerWaitResult{state: &os.ProcessState{}}
		}()
		return nil
	})
	if err != nil {
		t.Fatalf("awaitWorkerExit after slow termination: %v", err)
	}
	if result.state == nil {
		t.Fatal("awaitWorkerExit returned without the completed process state")
	}
	select {
	case <-terminationStarted:
	default:
		t.Fatal("termination was not attempted")
	}
	if elapsed := time.Since(started); elapsed < 2*timeout {
		t.Fatalf("awaitWorkerExit returned after %s; slow termination was not accounted for", elapsed)
	}
}

func TestAwaitWorkerExitHonorsShutdownContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan workerWaitResult)
	terminated := make(chan struct{})
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	started := time.Now()
	result, err := awaitWorkerExit(ctx, done, 40*time.Millisecond, func() error {
		close(terminated)
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "after forced termination") {
		t.Fatalf("awaitWorkerExit error = %v, want bounded post-termination timeout", err)
	}
	if result.state != nil || result.err != nil {
		t.Fatalf("awaitWorkerExit result = %+v, want empty result", result)
	}
	select {
	case <-terminated:
	default:
		t.Fatal("shutdown context cancellation did not trigger forced termination")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("context cancellation was not honored promptly: %s", elapsed)
	}
}

func TestAwaitWorkerExitPrefersCompletedWaitOnCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	expected := workerWaitResult{err: errors.New("worker exited")}
	done := make(chan workerWaitResult, 1)
	done <- expected
	terminated := false
	result, err := awaitWorkerExit(ctx, done, time.Second, func() error {
		terminated = true
		return nil
	})
	if err != nil {
		t.Fatalf("awaitWorkerExit error = %v, want nil", err)
	}
	if result.err != expected.err {
		t.Fatalf("wait result error = %v, want %v", result.err, expected.err)
	}
	if terminated {
		t.Fatal("termination was attempted after Wait had already completed")
	}
}

func TestAwaitWorkerExitDoesNotTerminateWorkerThatExitsGracefully(t *testing.T) {
	expected := workerWaitResult{err: errors.New("worker exit status")}
	terminated := false
	result, err := awaitWorkerExit(context.Background(), func() <-chan workerWaitResult {
		done := make(chan workerWaitResult, 1)
		done <- expected
		return done
	}(), time.Second, func() error {
		terminated = true
		return nil
	})
	if err != nil {
		t.Fatalf("awaitWorkerExit error = %v, want nil", err)
	}
	if result.err != expected.err {
		t.Fatalf("wait result error = %v, want %v", result.err, expected.err)
	}
	if terminated {
		t.Fatal("termination was attempted despite graceful process exit")
	}
}

type countingGenerationPin struct {
	mu     sync.Mutex
	closes int
}

func (p *countingGenerationPin) Close() error {
	p.mu.Lock()
	p.closes++
	p.mu.Unlock()
	return nil
}

func (p *countingGenerationPin) closeCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closes
}

// TestSharedWorkerPoolOwnsOneGenerationPin verifies that shared worker-pool
// lifetime, rather than an individual provider instance, owns the generation pin.
func TestSharedWorkerPoolOwnsOneGenerationPin(t *testing.T) {
	root := t.TempDir()
	entrypoint := filepath.Join(root, "runtime")
	if err := os.WriteFile(entrypoint, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	pin := &countingGenerationPin{}
	acquisitions := 0
	spec := provider.Spec{
		Type: "example:pool-pin", Version: "1.0.0", Digest: "sha256:pool-pin",
		Protocol: executor.ProtocolV1, Entrypoint: entrypoint, RootDir: root,
		AcquireGenerationPin: func(context.Context) (io.Closer, error) {
			acquisitions++
			return pin, nil
		},
	}
	r := New(slog.New(slog.DiscardHandler))
	first, err := r.Start(context.Background(), spec)
	if err != nil {
		t.Fatalf("first Start: %v", err)
	}
	second, err := r.Start(context.Background(), spec)
	if err != nil {
		t.Fatalf("second Start: %v", err)
	}
	if acquisitions != 1 {
		t.Fatalf("pin acquisitions = %d, want 1", acquisitions)
	}
	if err := first.Close(context.Background()); err != nil {
		t.Fatalf("close first holder: %v", err)
	}
	if got := pin.closeCount(); got != 0 {
		t.Fatalf("pin closed after non-final holder: %d", got)
	}
	if err := second.Close(context.Background()); err != nil {
		t.Fatalf("close final holder: %v", err)
	}
	if got := pin.closeCount(); got != 1 {
		t.Fatalf("pin close count = %d, want 1", got)
	}
}

type authoritativeWorkerContainment struct {
	closeCalls int
	waitCalls  int
}

func (c *authoritativeWorkerContainment) Close() error {
	c.closeCalls++
	return nil
}

func (c *authoritativeWorkerContainment) CloseContext(context.Context) error {
	c.closeCalls++
	return nil
}

func (c *authoritativeWorkerContainment) WaitForWorkerDescendants(context.Context) error {
	c.waitCalls++
	return errors.New("duplicate descendant teardown must not be invoked")
}

func TestWorkerShutdownUsesAuthoritativeContainmentExactlyOnce(t *testing.T) {
	containment := &authoritativeWorkerContainment{}
	w := &worker{
		process:       &os.Process{Pid: 1},
		wait:          func() (*os.ProcessState, error) { return &os.ProcessState{}, nil },
		terminateProc: func() error { return os.ErrProcessDone },
		containment:   containment,
		logger:        slog.New(slog.DiscardHandler),
	}
	if err := w.shutdown(context.Background()); err != nil {
		t.Fatalf("worker shutdown: %v", err)
	}
	if containment.waitCalls != 0 {
		t.Fatalf("WaitForWorkerDescendants calls = %d, want 0; CloseContext owns the authoritative join", containment.waitCalls)
	}
	if containment.closeCalls != 1 {
		t.Fatalf("containment close calls = %d, want exactly 1", containment.closeCalls)
	}
}

type contextAwareWorkerContainment struct {
	ctx    context.Context
	called bool
}

func (c *contextAwareWorkerContainment) Close() error {
	return errors.New("legacy Close should not be called")
}

func (c *contextAwareWorkerContainment) CloseContext(ctx context.Context) error {
	c.called = true
	c.ctx = ctx
	return nil
}

func TestCloseWorkerContainmentPropagatesShutdownContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	containment := &contextAwareWorkerContainment{}
	if err := closeWorkerContainment(ctx, containment); err != nil {
		t.Fatalf("closeWorkerContainment: %v", err)
	}
	if !containment.called {
		t.Fatal("CloseContext was not selected for context-aware containment")
	}
	if containment.ctx != ctx {
		t.Fatal("shutdown context was not propagated to containment")
	}
}

func TestCloseWorkerContainmentSupportsLegacyClosers(t *testing.T) {
	wantErr := errors.New("legacy containment close failed")
	legacy := failingWorkerContainment{err: wantErr}
	if err := closeWorkerContainment(context.Background(), legacy); !errors.Is(err, wantErr) {
		t.Fatalf("closeWorkerContainment error = %v, want %v", err, wantErr)
	}
}

type blockingWorkerContainment struct {
	entered chan struct{}
	release chan struct{}
	err     error
	once    sync.Once
}

func (c *blockingWorkerContainment) Close() error {
	c.once.Do(func() { close(c.entered) })
	<-c.release
	return c.err
}

// TestWorkerCloseReplaysTeardownFailureToPoolShutdown covers the race where a
// worker is being discarded while the pool concurrently shuts down. Every
// caller must observe the same teardown result so the pool cannot release its
// generation pin after another caller failed to stop the worker.
func TestWorkerCloseReplaysTeardownFailureToPoolShutdown(t *testing.T) {
	wantErr := errors.New("worker containment close failed")
	containment := &blockingWorkerContainment{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		err:     wantErr,
	}
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:worker-close-race"},
		executor.ProtocolV1,
		1,
		slog.New(slog.DiscardHandler),
		pin,
	)
	worker := &worker{
		containment: containment,
		logger:      slog.New(slog.DiscardHandler),
	}
	pool.mu.Lock()
	pool.workers = append(pool.workers, worker)
	pool.mu.Unlock()

	firstClose := make(chan error, 1)
	go func() { firstClose <- worker.close(context.Background()) }()
	<-containment.entered

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- pool.shutdown(context.Background()) }()
	close(containment.release)

	if err := <-firstClose; !errors.Is(err, wantErr) {
		t.Fatalf("first worker close = %v, want %v", err, wantErr)
	}
	if err := <-shutdownDone; !errors.Is(err, wantErr) {
		t.Fatalf("pool shutdown = %v, want the worker teardown failure %v", err, wantErr)
	}
	if got := pin.closeCount(); got != 0 {
		t.Fatalf("generation pin close count = %d, want 0 while worker teardown is unconfirmed", got)
	}

	retainedWorkerGenerationPins.Lock()
	found := false
	for i, retained := range retainedWorkerGenerationPins.pins {
		if retained.closer == pin {
			found = true
			retainedWorkerGenerationPins.pins = append(retainedWorkerGenerationPins.pins[:i], retainedWorkerGenerationPins.pins[i+1:]...)
			break
		}
	}
	retainedWorkerGenerationPins.Unlock()
	if !found {
		t.Fatal("generation pin was not quarantined after worker teardown failed")
	}
}

type workerContainmentFunc func() error

func (f workerContainmentFunc) Close() error { return f() }

type pointerWorkerContainment struct {
	close func() error
}

func (c *pointerWorkerContainment) Close() error {
	return c.close()
}

type failingWorkerContainment struct{ err error }

func (c failingWorkerContainment) Close() error { return c.err }

func TestDiscardWorkerContainmentFailureClosesPoolAndQuarantinesGenerationPin(t *testing.T) {
	wantErr := errors.New("descendant containment could not be closed")
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:discard-containment-failure"},
		executor.ProtocolV1,
		1,
		slog.New(slog.DiscardHandler),
		pin,
	)
	w := &worker{
		// Model a started process whose wait result cannot prove an exit. A
		// containment-close failure is recoverable only after the primary
		// process has independently been reaped; this fixture must exercise
		// the permanent fail-closed path instead.
		process:       &os.Process{Pid: 424245},
		wait:          func() (*os.ProcessState, error) { return nil, nil },
		terminateProc: func() error { return nil },
		containment:   failingWorkerContainment{err: wantErr},
		logger:        slog.New(slog.DiscardHandler),
	}
	pool.mu.Lock()
	pool.workers = append(pool.workers, w)
	pool.mu.Unlock()

	pool.discardWorker(w)

	pool.mu.Lock()
	closed := pool.closed
	remaining := len(pool.workers)
	pool.mu.Unlock()
	if !closed {
		t.Fatal("pool remained open after worker containment teardown failed")
	}
	if remaining != 0 {
		t.Fatalf("workers remaining = %d, want discarded worker removed", remaining)
	}
	if err := pool.shutdown(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("pool shutdown error = %v, want original containment failure %v", err, wantErr)
	}
	if got := pin.closeCount(); got != 0 {
		t.Fatalf("generation pin close count = %d, want 0 after uncertain descendant teardown", got)
	}

	retainedWorkerGenerationPins.Lock()
	found := false
	for i, retained := range retainedWorkerGenerationPins.pins {
		if retained.closer == pin {
			found = true
			retainedWorkerGenerationPins.pins = append(retainedWorkerGenerationPins.pins[:i], retainedWorkerGenerationPins.pins[i+1:]...)
			break
		}
	}
	retainedWorkerGenerationPins.Unlock()
	if !found {
		t.Fatal("generation pin was not quarantined after discarded worker teardown failed")
	}
}

func TestStartupRollbackWithoutConfirmedProcessExitRemainsFailClosed(t *testing.T) {
	wantErr := errors.New("containment cleanup failed without a process exit proof")
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:rollback-without-process-proof"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin,
	)
	err := pool.rollbackStartedWorker(nil, nil, nil, failingWorkerContainment{err: wantErr}, t.TempDir())
	if !errors.Is(err, wantErr) {
		t.Fatalf("rollback error = %v, want %v", err, wantErr)
	}
	pool.mu.Lock()
	teardownErr := pool.teardownErr
	pool.mu.Unlock()
	if teardownErr == nil {
		t.Fatal("rollback without a process-exit proof was treated as recoverable")
	}
	if err := pool.shutdown(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("pool shutdown error = %v, want retained containment failure", err)
	}
	if got := pin.closeCount(); got != 0 {
		t.Fatalf("generation pin close count = %d, want 0 while process/containment state is unproven", got)
	}
	var failedIncident bool
	for _, incident := range ProcessCleanupIncidents() {
		if incident.RuntimeType == "example:rollback-without-process-proof" {
			failedIncident = incident.State == ProcessCleanupIncidentFailed && !incident.ProcessReaped
		}
	}
	if !failedIncident {
		t.Fatal("unconfirmed process rollback was not recorded as a failed cleanup incident")
	}
}

func TestStartingWorkerContainmentFailureRecoversDuringPoolRetirement(t *testing.T) {
	wantErr := errors.New("startup worker containment close failed")
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:starting-containment-recovery"},
		executor.ProtocolV1,
		1,
		slog.New(slog.DiscardHandler),
		pin,
	)
	attempts := 0
	w := &worker{
		// Startup has not published a process yet. The first containment
		// close fails transiently; retirement owns the retained handle and
		// must retry it before releasing the generation pin.
		containment: &pointerWorkerContainment{close: func() error {
			attempts++
			if attempts == 1 {
				return wantErr
			}
			return nil
		}},
		logger: slog.New(slog.DiscardHandler),
	}
	gotErr := pool.closeStartingWorker(w, errors.New("worker initialization failed"))
	if !errors.Is(gotErr, wantErr) {
		t.Fatalf("startup cleanup error = %v, want containment error %v", gotErr, wantErr)
	}

	pool.mu.Lock()
	closed := pool.closed
	teardownErr := pool.teardownErr
	pool.mu.Unlock()
	if !closed {
		t.Fatal("pool remained open after startup worker containment failure")
	}
	if teardownErr != nil {
		t.Fatalf("recoverable containment failure poisoned pool teardown: %v", teardownErr)
	}
	if err := pool.shutdown(context.Background()); err != nil {
		t.Fatalf("pool shutdown failed after retained containment retry: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("containment close attempts = %d, want initial failure plus one retirement retry", attempts)
	}
	var recovered bool
	for _, incident := range ProcessCleanupIncidents() {
		if incident.RuntimeType == "example:starting-containment-recovery" {
			recovered = incident.State == ProcessCleanupIncidentRecovered &&
				incident.ContainmentClosed && incident.ContainmentAttempts == 2
		}
	}
	if !recovered {
		for _, incident := range ProcessCleanupIncidents() {
			if incident.RuntimeType == "example:starting-containment-recovery" {
				t.Errorf("startup incident after retry: %+v", incident)
			}
		}
		t.Fatal("startup containment incident was not marked recovered after the pool's successful retry")
	}
	if got := pin.closeCount(); got != 1 {
		t.Fatalf("generation pin close count = %d, want 1 after authoritative containment retry", got)
	}
}

func TestShutdownObservesStartupTeardownFailureRecordedWhileWaiting(t *testing.T) {
	wantErr := errors.New("startup containment cleanup failed during shutdown")
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:startup-shutdown-race"},
		executor.ProtocolV1,
		1,
		slog.New(slog.DiscardHandler),
		pin,
	)
	if !pool.reserveSlot() {
		t.Fatal("failed to reserve worker startup slot")
	}

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- pool.shutdown(context.Background()) }()
	<-pool.closedCh

	w := &worker{
		containment: failingWorkerContainment{err: wantErr},
		logger:      slog.New(slog.DiscardHandler),
	}
	startupErr := pool.closeStartingWorker(w, errors.New("worker startup failed"))
	if !errors.Is(startupErr, wantErr) {
		t.Fatalf("startup cleanup error = %v, want %v", startupErr, wantErr)
	}
	pool.releaseSlot()

	if err := <-shutdownDone; !errors.Is(err, wantErr) {
		t.Fatalf("shutdown error = %v, want startup teardown failure %v", err, wantErr)
	}
	if got := pin.closeCount(); got != 0 {
		t.Fatalf("generation pin close count = %d, want 0", got)
	}
	retainedWorkerGenerationPins.Lock()
	found := false
	for i, retained := range retainedWorkerGenerationPins.pins {
		if retained.closer == pin {
			found = true
			retainedWorkerGenerationPins.pins = append(retainedWorkerGenerationPins.pins[:i], retainedWorkerGenerationPins.pins[i+1:]...)
			break
		}
	}
	retainedWorkerGenerationPins.Unlock()
	if !found {
		t.Fatal("generation pin was not quarantined after concurrent startup teardown failure")
	}
}

type failingGenerationPin struct {
	mu     sync.Mutex
	closes int
	err    error
}

func (p *failingGenerationPin) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closes++
	return p.err
}

// TestWorkerPoolRetainsGenerationPinWhenPinReleaseFails verifies a failed
// release is quarantined so an os.File finalizer cannot drop the OS lock.
func TestWorkerPoolRetainsGenerationPinWhenPinReleaseFails(t *testing.T) {
	wantErr := errors.New("pin close failed")
	pin := &failingGenerationPin{err: wantErr}
	pool := newWorkerPool(provider.Spec{Type: "example:pin-close-failure"}, executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin)
	if err := pool.shutdown(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("shutdown error = %v, want wrapped %v", err, wantErr)
	}
	pin.mu.Lock()
	closes := pin.closes
	pin.mu.Unlock()
	if closes != 1 {
		t.Fatalf("pin close count = %d, want 1", closes)
	}
	retainedWorkerGenerationPins.Lock()
	found := false
	for i, retained := range retainedWorkerGenerationPins.pins {
		if retained.closer == pin {
			found = true
			retainedWorkerGenerationPins.pins = append(retainedWorkerGenerationPins.pins[:i], retainedWorkerGenerationPins.pins[i+1:]...)
			break
		}
	}
	retainedWorkerGenerationPins.Unlock()
	if !found {
		t.Fatal("failed generation pin was not retained in process quarantine")
	}
}

// TestProviderStartFailsClosedWhenWorkerPoolPinCannotBeAcquired verifies the
// provider never publishes a new worker pool without its required generation pin.
func TestProviderStartFailsClosedWhenWorkerPoolPinCannotBeAcquired(t *testing.T) {
	root := t.TempDir()
	entrypoint := filepath.Join(root, "runtime")
	if err := os.WriteFile(entrypoint, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	wantErr := errors.New("pin acquisition failed")
	spec := provider.Spec{
		Type: "example:pin-acquire-failure", Version: "1.0.0", Digest: "sha256:pin-acquire-failure",
		Protocol: executor.ProtocolV1, Entrypoint: entrypoint, RootDir: root,
		AcquireGenerationPin: func(context.Context) (io.Closer, error) {
			return nil, wantErr
		},
	}
	r := New(slog.New(slog.DiscardHandler))
	if _, err := r.Start(context.Background(), spec); !errors.Is(err, wantErr) {
		t.Fatalf("Start error = %v, want wrapped %v", err, wantErr)
	}
	r.mu.RLock()
	pools := len(r.pools)
	r.mu.RUnlock()
	if pools != 0 {
		t.Fatalf("provider published %d pools after pin acquisition failed, want 0", pools)
	}
}

// TestWorkerProcessRetainsTransferredGenerationPin verifies that the process
// provider gives the child an independent pin before its entrypoint executes.
// It then drops both host-side leases and proves the child keeps an exclusive
// collector blocked until the worker process exits.
func TestWorkerProcessRetainsTransferredGenerationPin(t *testing.T) {
	if !workerPinTransferSupported() {
		t.Skip("worker generation-pin descriptor transfer is Unix-only")
	}

	lockPath := filepath.Join(t.TempDir(), "generation.lock")
	hostPin, err := runtimepin.Acquire(context.Background(), lockPath, runtimepin.Shared)
	if err != nil {
		t.Fatalf("acquire host generation pin: %v", err)
	}
	defer hostPin.Close()

	spec := newSpec("example:worker-pin-transfer", fixtures.grpcEcho, executor.ProtocolV1, 1)
	spec.Version = "1.0.0"
	spec.Digest = "sha256:worker-pin-transfer"
	spec.AcquireGenerationPin = func(ctx context.Context) (io.Closer, error) {
		return hostPin.ForkShared(ctx)
	}
	r := New(slog.New(slog.DiscardHandler))
	instance, err := r.Start(context.Background(), spec)
	if err != nil {
		t.Fatalf("start process provider instance: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := instance.Execute(ctx, &executor.Request{Params: map[string]any{"probe": true}}); err != nil {
		_ = instance.Close(context.Background())
		t.Fatalf("execute through transferred-pin worker: %v", err)
	}

	pool := poolForTest(t, instance)
	// Simulate loss of host-side references while leaving the worker alive.
	pool.mu.Lock()
	poolPin := pool.generationPin
	pool.generationPin = nil
	pool.mu.Unlock()
	if poolPin != nil {
		if err := poolPin.Close(); err != nil {
			t.Fatalf("close pool-side pin: %v", err)
		}
	}
	if err := hostPin.Close(); err != nil {
		t.Fatalf("close host-side pin: %v", err)
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancelProbe()
	if _, err := runtimepin.Acquire(probeCtx, lockPath, runtimepin.Exclusive); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("exclusive pin while worker alive = %v, want deadline exceeded", err)
	}

	if err := instance.Close(context.Background()); err != nil {
		t.Fatalf("close worker instance: %v", err)
	}
	collectCtx, cancelCollect := context.WithTimeout(context.Background(), time.Second)
	defer cancelCollect()
	exclusive, err := runtimepin.Acquire(collectCtx, lockPath, runtimepin.Exclusive)
	if err != nil {
		t.Fatalf("exclusive pin after worker exit: %v", err)
	}
	_ = exclusive.Close()
}

// TestWorkerStartFailureReleasesTransferredGenerationPin verifies a failed
// process start closes the detached descriptor instead of leaking a shared lock.
func TestWorkerStartFailureReleasesTransferredGenerationPin(t *testing.T) {
	if !workerPinTransferSupported() {
		t.Skip("worker generation-pin descriptor transfer is Unix-only")
	}

	lockPath := filepath.Join(t.TempDir(), "generation.lock")
	hostPin, err := runtimepin.Acquire(context.Background(), lockPath, runtimepin.Shared)
	if err != nil {
		t.Fatalf("acquire host generation pin: %v", err)
	}
	defer hostPin.Close()

	root := t.TempDir()
	entrypoint := filepath.Join(root, "worker")
	if err := os.WriteFile(entrypoint, []byte("worker fixture"), 0o700); err != nil {
		t.Fatalf("create temporary entrypoint: %v", err)
	}
	spec := provider.Spec{
		Type: "example:worker-start-failure", Version: "1.0.0",
		Digest: "sha256:worker-start-failure", Protocol: executor.ProtocolV1,
		Entrypoint: entrypoint, RootDir: root,
		AcquireGenerationPin: func(ctx context.Context) (io.Closer, error) {
			return hostPin.ForkShared(ctx)
		},
	}
	r := New(slog.New(slog.DiscardHandler))
	instance, err := r.Start(context.Background(), spec)
	if err != nil {
		t.Fatalf("start provider instance: %v", err)
	}
	if err := os.Remove(entrypoint); err != nil {
		t.Fatalf("remove entrypoint before worker start: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	_, executeErr := instance.Execute(ctx, &executor.Request{})
	cancel()
	if executeErr == nil {
		_ = instance.Close(context.Background())
		t.Fatal("Execute succeeded after its entrypoint was removed")
	}
	if err := instance.Close(context.Background()); err != nil {
		t.Fatalf("close instance after failed worker start: %v", err)
	}
	if err := hostPin.Close(); err != nil {
		t.Fatalf("close host generation pin: %v", err)
	}

	collectCtx, cancelCollect := context.WithTimeout(context.Background(), time.Second)
	defer cancelCollect()
	exclusive, err := runtimepin.Acquire(collectCtx, lockPath, runtimepin.Exclusive)
	if err != nil {
		t.Fatalf("exclusive pin after failed worker start: %v", err)
	}
	_ = exclusive.Close()
}

// TestProviderClosePreservesEveryPoolShutdownError verifies provider-level
// teardown retains the identity of failures from every pool. Callers need
// errors.Is/errors.As to distinguish cancellation, process-reaping failures,
// and generation-pin quarantine rather than parsing a flattened error string.
// TestProviderCloseCanBeRejoinedAfterCallerDeadline verifies Provider.Close
// does not publish completion merely because one caller stopped waiting. A
// later Close call must be able to join the still-running pool teardown.
func TestProviderCloseCanBeRejoinedAfterCallerDeadline(t *testing.T) {
	pool := newWorkerPool(provider.Spec{Type: "example:provider-close-deadline"}, executor.ProtocolV1, 1, nil)
	pool.starts.Add(1)

	rt := New(nil)
	rt.pools = map[string]*workerPool{"provider-close": pool}

	firstDone := make(chan error, 1)
	go func() { firstDone <- rt.Close(context.Background()) }()

	select {
	case <-pool.startCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("Provider.Close did not begin pool shutdown")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := rt.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second Provider.Close = %v, want caller deadline", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("second Provider.Close ignored its context for %s", elapsed)
	}
	select {
	case <-rt.closeDone:
		t.Fatal("Provider.Close published completion while pool startup was still active")
	default:
	}

	pool.starts.Done()
	if err := <-firstDone; err != nil {
		t.Fatalf("first Provider.Close: %v", err)
	}
	if err := rt.Close(context.Background()); err != nil {
		t.Fatalf("later Provider.Close did not observe completed teardown: %v", err)
	}
}

func TestProviderClosePreservesEveryPoolShutdownError(t *testing.T) {
	firstErr := errors.New("first pool teardown failed")
	secondErr := errors.New("second pool teardown failed")

	first := newWorkerPool(provider.Spec{Type: "example:first"}, executor.ProtocolV1, 1, nil)
	first.teardownErr = firstErr
	second := newWorkerPool(provider.Spec{Type: "example:second"}, executor.ProtocolV1, 1, nil)
	second.teardownErr = secondErr

	rt := New(nil)
	rt.pools = map[string]*workerPool{
		"first":  first,
		"second": second,
	}

	closeErr := rt.Close(context.Background())
	if closeErr == nil {
		t.Fatal("Provider.Close() = nil, want aggregated pool teardown errors")
	}
	for _, want := range []error{firstErr, secondErr} {
		if !errors.Is(closeErr, want) {
			t.Errorf("Provider.Close() error %v does not preserve cause %v", closeErr, want)
		}
	}

	// Concurrent/repeated Close callers observe the same completed result.
	if repeatedErr := rt.Close(context.Background()); !errors.Is(repeatedErr, firstErr) || !errors.Is(repeatedErr, secondErr) {
		t.Errorf("repeated Provider.Close() error = %v, want both original causes", repeatedErr)
	}
}

// TestProviderCloseShutsDownIndependentPoolsConcurrently ensures a slow
// Executor pool cannot consume the shutdown window before other pools begin
// teardown. Each pool's shutdown callback is reached before either is released.
func TestProviderCloseShutsDownIndependentPoolsConcurrently(t *testing.T) {
	first := newWorkerPool(provider.Spec{Type: "example:first"}, executor.ProtocolV1, 1, nil)
	second := newWorkerPool(provider.Spec{Type: "example:second"}, executor.ProtocolV1, 1, nil)

	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	first.onShutdown = func() {
		entered <- struct{}{}
		<-release
	}
	second.onShutdown = func() {
		entered <- struct{}{}
		<-release
	}

	rt := New(nil)
	rt.pools = map[string]*workerPool{"first": first, "second": second}
	closeDone := make(chan error, 1)
	go func() { closeDone <- rt.Close(context.Background()) }()

	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(time.Second):
			close(release)
			<-closeDone
			t.Fatal("Provider.Close did not start every pool shutdown concurrently")
		}
	}
	close(release)
	if err := <-closeDone; err != nil {
		t.Fatalf("Provider.Close: %v", err)
	}
}

// TestPoolShutdownPreservesGracefulWorkerExit verifies that pool shutdown
// cancels pending starts without cancelling the process context of workers
// that have already completed startup. The worker must receive Shutdown and
// exit before CommandContext cancellation becomes observable.
func TestPoolShutdownPreservesGracefulWorkerExit(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	pool := newWorkerPool(provider.Spec{Type: "example:graceful-pool"}, executor.ProtocolV1, 1, logger)

	processContextCancelled := make(chan struct{})
	context.AfterFunc(pool.lifetimeCtx, func() { close(processContextCancelled) })

	gracefulExit := make(chan struct{})
	shutdownRPC := make(chan struct{})
	cancelledBeforeShutdown := make(chan struct{})
	worker := &worker{
		process: &os.Process{Pid: 12345},
		wait: func() (*os.ProcessState, error) {
			<-gracefulExit
			return &os.ProcessState{}, nil
		},
		client: gracefulShutdownClient{onShutdown: func() {
			select {
			case <-processContextCancelled:
				close(cancelledBeforeShutdown)
			default:
			}
			close(shutdownRPC)
			close(gracefulExit)
		}},
		cancelProc: func() {},
		terminateProc: func() error {
			return errors.New("unexpected forced termination")
		},
		socketDir: t.TempDir(),
		logger:    logger,
	}
	pool.mu.Lock()
	pool.workers = append(pool.workers, worker)
	pool.mu.Unlock()

	if err := pool.shutdown(context.Background()); err != nil {
		t.Fatalf("pool shutdown: %v", err)
	}
	<-shutdownRPC
	select {
	case <-cancelledBeforeShutdown:
		t.Fatal("pool cancelled the worker process context before its graceful Shutdown RPC")
	default:
	}
	select {
	case <-processContextCancelled:
	case <-time.After(time.Second):
		t.Fatal("pool process context was not released after worker shutdown")
	}
	select {
	case <-gracefulExit:
	default:
		t.Fatal("worker did not exit through the graceful shutdown RPC")
	}
}

// TestRecordTeardownFailureDoesNotAbortOtherWorkers verifies that one worker's
// uncertain teardown closes pool admission without cancelling healthy workers'
// process context before pool shutdown can send their graceful Shutdown RPC.
func TestRecordTeardownFailureDoesNotAbortOtherWorkers(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	pool := newWorkerPool(provider.Spec{Type: "example:partial-teardown"}, executor.ProtocolV1, 1, logger)

	startCancelled := make(chan struct{})
	processCancelled := make(chan struct{})
	context.AfterFunc(pool.startCtx, func() { close(startCancelled) })
	context.AfterFunc(pool.lifetimeCtx, func() { close(processCancelled) })

	pool.recordTeardownFailure(errors.New("one worker could not be reaped"))
	select {
	case <-startCancelled:
	case <-time.After(time.Second):
		t.Fatal("teardown failure did not cancel pending worker starts")
	}
	select {
	case <-processCancelled:
		t.Fatal("teardown failure cancelled the process context before pool shutdown")
	default:
	}

	gracefulExit := make(chan struct{})
	shutdownRPC := make(chan struct{})
	worker := &worker{
		process: &os.Process{Pid: 12345},
		wait: func() (*os.ProcessState, error) {
			<-gracefulExit
			return &os.ProcessState{}, nil
		},
		client: gracefulShutdownClient{onShutdown: func() {
			select {
			case <-processCancelled:
				t.Error("process context cancelled before graceful Shutdown RPC")
			default:
			}
			close(shutdownRPC)
			close(gracefulExit)
		}},
		cancelProc: func() {},
		terminateProc: func() error {
			return errors.New("unexpected forced termination")
		},
		socketDir: t.TempDir(),
		logger:    logger,
	}
	pool.mu.Lock()
	pool.workers = append(pool.workers, worker)
	pool.mu.Unlock()

	if err := pool.shutdown(context.Background()); err == nil {
		t.Fatal("pool shutdown succeeded despite the recorded teardown failure")
	}
	<-shutdownRPC
	select {
	case <-processCancelled:
	case <-time.After(time.Second):
		t.Fatal("pool shutdown did not cancel process context after worker teardown")
	}
}

// TestPoolShutdownClosesWorkersConcurrently ensures a slow worker cannot
// prevent other workers from receiving their graceful Shutdown RPC.
func TestPoolShutdownClosesWorkersConcurrently(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	pool := newWorkerPool(provider.Spec{Type: "example:concurrent-workers"}, executor.ProtocolV1, 2, logger)
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	var workers []*worker

	for i := 0; i < 2; i++ {
		gracefulExit := make(chan struct{})
		w := &worker{
			process: &os.Process{Pid: 12345 + i},
			wait: func() (*os.ProcessState, error) {
				<-gracefulExit
				return &os.ProcessState{}, nil
			},
			client: gracefulShutdownClient{onShutdown: func() {
				entered <- struct{}{}
				<-release
				close(gracefulExit)
			}},
			cancelProc: func() {},
			terminateProc: func() error {
				return errors.New("unexpected forced termination")
			},
			socketDir: t.TempDir(),
			logger:    logger,
		}
		workers = append(workers, w)
	}
	pool.mu.Lock()
	pool.workers = append(pool.workers, workers...)
	pool.mu.Unlock()

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- pool.shutdown(context.Background()) }()
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(time.Second):
			close(release)
			<-shutdownDone
			t.Fatal("pool shutdown did not start every worker teardown concurrently")
		}
	}
	close(release)
	if err := <-shutdownDone; err != nil {
		t.Fatalf("pool shutdown: %v", err)
	}
}

// TestPoolShutdownHonorsEachCallersContext verifies a caller can stop
// waiting for shutdown while startup cleanup continues to own the generation
// pin. A later caller can still observe the single shared teardown result.
func TestPoolDoesNotLeaseWorkerPublishedBeforeShutdown(t *testing.T) {
	pool := newWorkerPool(provider.Spec{Type: "example:publication-race"}, executor.ProtocolV1, 1, slog.New(slog.DiscardHandler))
	worker := &worker{}
	worker.healthy.Store(true)

	pool.mu.Lock()
	pool.workers = append(pool.workers, worker)
	pool.markClosedLocked()
	pool.mu.Unlock()

	if err := pool.admitStartedWorker(worker); err == nil {
		t.Fatal("admitted a newly published worker after pool shutdown began")
	}
}

func TestPoolShutdownHonorsEachCallersContext(t *testing.T) {
	reader, pin, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	pool := newWorkerPool(provider.Spec{Type: "example:shutdown-deadline"}, executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin)
	pool.starts.Add(1)

	firstDone := make(chan error, 1)
	go func() { firstDone <- pool.shutdown(context.Background()) }()

	select {
	case <-pool.startCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("shutdown did not cancel pending starts")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := pool.shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second shutdown = %v, want caller deadline", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("second shutdown ignored its context for %s", elapsed)
	}
	if _, err := pin.Write([]byte("still pinned")); err != nil {
		t.Fatalf("shutdown released generation pin while startup was still active: %v", err)
	}

	// Startup owns the launch reservation until its cleanup path completes.
	// Shutdown must not release the pool pin or publish completion before it.
	select {
	case <-pool.shutdownDone:
		t.Fatal("shutdown completed while a startup reservation remained")
	default:
	}
	pool.starts.Done()

	if err := <-firstDone; err != nil {
		t.Fatalf("first shutdown: %v", err)
	}
	if err := pool.shutdown(context.Background()); err != nil {
		t.Fatalf("completed shutdown did not replay its result: %v", err)
	}
	if _, err := pin.Write([]byte("closed")); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("generation pin write after completed shutdown = %v, want os.ErrClosed", err)
	}
}

// TestPoolInstanceCloseHonorsEachCallersContext verifies a timed-out
// Close call does not permanently cache its caller's deadline as the instance
// teardown result. A later caller can join the same holder release.
// TestPoolShutdownInitiatorDeadlineDoesNotCancelTeardown verifies that the
// first caller's deadline only bounds that caller's wait. The pool must finish
// worker containment cleanup and release its generation pin after a later
// caller (or no caller) remains to wait for it.
func TestPoolShutdownInitiatorDeadlineDoesNotCancelTeardown(t *testing.T) {
	containment := &blockingWorkerContainment{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:shutdown-initiator-deadline"},
		executor.ProtocolV1,
		1,
		slog.New(slog.DiscardHandler),
		pin,
	)
	w := &worker{containment: containment, logger: slog.New(slog.DiscardHandler)}
	w.healthy.Store(true)
	pool.mu.Lock()
	pool.workers = append(pool.workers, w)
	pool.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := pool.shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("initiating shutdown = %v, want caller deadline", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("initiating shutdown ignored its caller deadline for %s", elapsed)
	}

	select {
	case <-containment.entered:
	case <-time.After(time.Second):
		t.Fatal("pool teardown did not continue after initiating caller returned")
	}
	if pin.closeCount() != 0 {
		t.Fatal("generation pin released while worker containment was still active")
	}
	close(containment.release)

	select {
	case <-pool.shutdownDone:
	case <-time.After(time.Second):
		t.Fatal("pool teardown did not complete after containment cleanup")
	}
	if pin.closeCount() != 1 {
		t.Fatal("pool teardown did not release generation pin after successful cleanup")
	}
	if err := pool.shutdown(context.Background()); err != nil {
		t.Fatalf("later shutdown did not observe successful teardown: %v", err)
	}
}

func TestPoolInstanceCloseHonorsEachCallersContext(t *testing.T) {
	pool := newWorkerPool(provider.Spec{Type: "example:instance-close-deadline"}, executor.ProtocolV1, 1, nil)
	pool.starts.Add(1)
	instance := newWorkerPoolInstance(pool)

	firstDone := make(chan error, 1)
	go func() { firstDone <- instance.Close(context.Background()) }()

	select {
	case <-pool.startCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("instance Close did not begin pool shutdown")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := instance.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second instance Close = %v, want caller deadline", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("second instance Close ignored its context for %s", elapsed)
	}

	pool.starts.Done()
	if err := <-firstDone; err != nil {
		t.Fatalf("first instance Close: %v", err)
	}
	if err := instance.Close(context.Background()); err != nil {
		t.Fatalf("later instance Close did not observe completed teardown: %v", err)
	}
}

func TestWorkerCloseHonorsEachCallersContext(t *testing.T) {
	containment := &blockingWorkerContainment{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	w := &worker{
		containment: containment,
		logger:      slog.New(slog.DiscardHandler),
	}

	firstDone := make(chan error, 1)
	go func() { firstDone <- w.close(context.Background()) }()
	select {
	case <-containment.entered:
	case <-time.After(time.Second):
		t.Fatal("first close did not enter containment teardown")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := w.close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second close = %v, want caller deadline", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("second close ignored its own context for %s", elapsed)
	}

	close(containment.release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first close: %v", err)
	}
	if err := w.close(context.Background()); err != nil {
		t.Fatalf("completed close did not replay its result: %v", err)
	}
}

func TestReapStartedWorkerBoundsUnresponsiveWait(t *testing.T) {
	releaseWait := make(chan struct{})
	waitReturned := make(chan struct{})
	terminateCalled := make(chan struct{}, 1)

	started := time.Now()
	err := reapStartedWorker(func() (*os.ProcessState, error) {
		defer close(waitReturned)
		<-releaseWait
		return nil, nil
	}, func() error {
		terminateCalled <- struct{}{}
		return nil
	}, 10*time.Millisecond, 424245, "test:unresponsive", "1.0.0", "sha256:test")
	if err == nil || !strings.Contains(err.Error(), "did not exit within") {
		t.Fatalf("reapStartedWorker error = %v, want bounded post-termination timeout", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("rollback reaping exceeded its bound: %s", elapsed)
	}
	select {
	case <-terminateCalled:
	default:
		t.Fatal("rollback did not retry process termination after the initial wait")
	}

	close(releaseWait)
	select {
	case <-waitReturned:
	case <-time.After(time.Second):
		t.Fatal("background process wait did not finish after release")
	}
}
func TestReapStartedWorkerRequiresExitStatus(t *testing.T) {
	err := reapStartedWorker(func() (*os.ProcessState, error) {
		return nil, nil
	}, func() error {
		t.Fatal("termination called after wait already completed")
		return nil
	}, time.Second, 424246, "test:missing-status", "1.0.0", "sha256:test")
	if err == nil || !strings.Contains(err.Error(), "without an exit status") {
		t.Fatalf("reapStartedWorker error = %v, want missing exit-status error", err)
	}
}
func TestPublishStartedWorkerRejectsCancelledStartup(t *testing.T) {
	pool := newWorkerPool(provider.Spec{Type: "example:cancelled-publication"}, executor.ProtocolV1, 1, slog.New(slog.DiscardHandler))
	if !pool.reserveSlot() {
		t.Fatal("reserveSlot() = false, want one startup reservation")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	worker := &worker{logger: slog.New(slog.DiscardHandler)}
	worker.healthy.Store(true)
	err := pool.publishStartedWorker(ctx, worker)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("publishStartedWorker error = %v, want context.Canceled", err)
	}

	pool.mu.Lock()
	registered := len(pool.workers)
	reserved := pool.reserved
	pool.mu.Unlock()
	if registered != 0 {
		t.Fatalf("published workers = %d, want 0 after startup cancellation", registered)
	}
	if reserved != 1 {
		t.Fatalf("reserved slots = %d, want startup caller to retain its reservation for rollback", reserved)
	}

	pool.releaseSlot()
	if err := pool.shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown after cancelled publication: %v", err)
	}
}

// blockingCloseGenerationPin lets a test hold acquisition rollback open while
// the initiating request's context changes independently.
type blockingCloseGenerationPin struct {
	entered chan struct{}
	release chan struct{}
	err     error
}

func (p *blockingCloseGenerationPin) Close() error {
	close(p.entered)
	<-p.release
	return p.err
}

// TestConcurrentProviderStartDoesNotRetryIndependentCancellationError ensures
// cancellation that happens during pin cleanup cannot retroactively reclassify
// an independent acquisition error as a creator-context cancellation.
func TestConcurrentProviderStartDoesNotRetryIndependentCancellationError(t *testing.T) {
	root := t.TempDir()
	entrypoint := filepath.Join(root, "runtime")
	if err := os.WriteFile(entrypoint, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}

	pin := &blockingCloseGenerationPin{entered: make(chan struct{}), release: make(chan struct{})}
	var mu sync.Mutex
	acquisitions := 0
	spec := provider.Spec{
		Type: "example:independent-acquisition-cancellation", Version: "1.0.0",
		Digest:   "sha256:independent-acquisition-cancellation",
		Protocol: executor.ProtocolV1, Entrypoint: entrypoint, RootDir: root,
		AcquireGenerationPin: func(context.Context) (io.Closer, error) {
			mu.Lock()
			acquisitions++
			attempt := acquisitions
			mu.Unlock()
			if attempt == 1 {
				// This error is returned while the creator context is still live.
				return pin, context.Canceled
			}
			return &countingGenerationPin{}, nil
		},
	}

	r := New(slog.New(slog.DiscardHandler))
	defer func() { _ = r.Close(context.Background()) }()

	creatorCtx, cancelCreator := context.WithCancel(context.Background())
	defer cancelCreator()
	creatorResult := make(chan error, 1)
	go func() {
		_, err := r.Start(creatorCtx, spec)
		creatorResult <- err
	}()

	select {
	case <-pin.entered:
	case <-time.After(time.Second):
		t.Fatal("creator did not enter generation-pin rollback")
	}

	waiterCtx := &doneSignalContext{Context: context.Background(), doneCalled: make(chan struct{})}
	waiterResult := make(chan error, 1)
	go func() {
		_, err := r.Start(waiterCtx, spec)
		waiterResult <- err
	}()
	select {
	case <-waiterCtx.doneCalled:
	case <-time.After(time.Second):
		t.Fatal("waiter did not join the active creation reservation")
	}

	// Cancellation occurs after the acquisition error was returned, but before
	// its pin cleanup completes. It must not change the failure's classification.
	cancelCreator()
	close(pin.release)

	if err := <-creatorResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("creator Start error = %v, want context.Canceled", err)
	}
	if err := <-waiterResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter Start error = %v, want the shared acquisition error", err)
	}
	mu.Lock()
	gotAcquisitions := acquisitions
	mu.Unlock()
	if gotAcquisitions != 1 {
		t.Fatalf("generation-pin acquisitions = %d, want 1 (no retry)", gotAcquisitions)
	}
}

// TestConcurrentProviderStartDoesNotRetryAfterPinReleaseFailure verifies that
// waiters receive the rollback failure instead of retrying pool creation when
// the creator's generation pin cannot be released.
func TestConcurrentProviderStartDoesNotRetryAfterPinReleaseFailure(t *testing.T) {
	root := t.TempDir()
	entrypoint := filepath.Join(root, "runtime")
	if err := os.WriteFile(entrypoint, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}

	releaseErr := errors.New("generation pin release failed")
	pin := &blockingCloseGenerationPin{
		entered: make(chan struct{}), release: make(chan struct{}), err: releaseErr,
	}
	var mu sync.Mutex
	acquisitions := 0
	spec := provider.Spec{
		Type: "example:pin-release-failure", Version: "1.0.0",
		Digest:   "sha256:pin-release-failure",
		Protocol: executor.ProtocolV1, Entrypoint: entrypoint, RootDir: root,
		AcquireGenerationPin: func(ctx context.Context) (io.Closer, error) {
			mu.Lock()
			acquisitions++
			mu.Unlock()
			<-ctx.Done()
			return pin, ctx.Err()
		},
	}

	r := New(slog.New(slog.DiscardHandler))
	defer func() { _ = r.Close(context.Background()) }()

	creatorCtx, cancelCreator := context.WithCancel(context.Background())
	creatorResult := make(chan error, 1)
	go func() {
		_, err := r.Start(creatorCtx, spec)
		creatorResult <- err
	}()
	// Wait until the acquisition callback is active before cancelling it.
	deadline := time.After(time.Second)
	for {
		mu.Lock()
		started := acquisitions
		mu.Unlock()
		if started == 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("creator did not begin generation-pin acquisition")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	cancelCreator()
	select {
	case <-pin.entered:
	case <-time.After(time.Second):
		t.Fatal("creator did not enter generation-pin rollback")
	}

	waiterCtx := &doneSignalContext{Context: context.Background(), doneCalled: make(chan struct{})}
	waiterResult := make(chan error, 1)
	go func() {
		_, err := r.Start(waiterCtx, spec)
		waiterResult <- err
	}()
	select {
	case <-waiterCtx.doneCalled:
	case <-time.After(time.Second):
		t.Fatal("waiter did not join the active creation reservation")
	}
	close(pin.release)

	if err := <-creatorResult; !errors.Is(err, releaseErr) {
		t.Fatalf("creator Start error = %v, want generation-pin release failure", err)
	}
	if err := <-waiterResult; !errors.Is(err, releaseErr) {
		t.Fatalf("waiter Start error = %v, want shared generation-pin release failure", err)
	}
	mu.Lock()
	gotAcquisitions := acquisitions
	mu.Unlock()
	if gotAcquisitions != 1 {
		t.Fatalf("generation-pin acquisitions = %d, want 1 (rollback failure must block retry)", gotAcquisitions)
	}
}

// TestProviderStartWaitsForPreviousPoolRetirement ensures a replacement pool
// for the same runtime identity cannot acquire a generation pin until the
// previous pool has completed worker and containment teardown.
func TestProviderStartWaitsForPreviousPoolRetirement(t *testing.T) {
	root := t.TempDir()
	entrypoint := filepath.Join(root, "runtime")
	if err := os.WriteFile(entrypoint, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}

	retirementEntered := make(chan struct{})
	releaseRetirement := make(chan struct{})
	oldPool := newWorkerPool(
		provider.Spec{Type: "example:retirement-barrier", Version: "1.0.0", Digest: "sha256:retirement"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler),
	)
	oldPool.onShutdown = func() {
		close(retirementEntered)
		<-releaseRetirement
	}

	r := New(slog.New(slog.DiscardHandler))
	key := instanceKey("example:retirement-barrier", "1.0.0", "sha256:retirement")
	r.pools[key] = oldPool
	oldShutdown := oldPool.beginShutdown(context.Background())
	select {
	case <-retirementEntered:
	case <-time.After(time.Second):
		t.Fatal("previous pool did not enter shutdown")
	}

	var acquisitions atomic.Int32
	spec := provider.Spec{
		Type: "example:retirement-barrier", Version: "1.0.0",
		Digest:   "sha256:retirement",
		Protocol: executor.ProtocolV1, Entrypoint: entrypoint, RootDir: root,
		AcquireGenerationPin: func(context.Context) (io.Closer, error) {
			acquisitions.Add(1)
			return &countingGenerationPin{}, nil
		},
	}
	startDone := make(chan error, 1)
	var instance provider.Instance
	startCtx := &doneSignalContext{Context: context.Background(), doneCalled: make(chan struct{})}
	go func() {
		var err error
		instance, err = r.Start(startCtx, spec)
		startDone <- err
	}()

	// Done is observed only after Start has reached the retirement wait. It
	// must not begin a second pin acquisition while old teardown is blocked.
	select {
	case <-startCtx.doneCalled:
	case <-time.After(time.Second):
		t.Fatal("replacement Start did not wait for previous pool retirement")
	}
	select {
	case err := <-startDone:
		t.Fatalf("replacement Start returned before previous shutdown: %v", err)
	default:
	}
	if got := acquisitions.Load(); got != 0 {
		t.Fatalf("generation-pin acquisitions before retirement completed = %d, want 0", got)
	}

	close(releaseRetirement)
	select {
	case <-oldShutdown:
	case <-time.After(time.Second):
		t.Fatal("previous pool shutdown did not complete")
	}
	if err := <-startDone; err != nil {
		t.Fatalf("replacement Start after retirement: %v", err)
	}
	if got := acquisitions.Load(); got != 1 {
		t.Fatalf("generation-pin acquisitions after retirement = %d, want 1", got)
	}
	if err := instance.Close(context.Background()); err != nil {
		t.Fatalf("close replacement instance: %v", err)
	}
	if err := r.Close(context.Background()); err != nil {
		t.Fatalf("close provider: %v", err)
	}
}

// TestProviderCloseJoinsAlreadyRetiringPools verifies provider shutdown does
// not return while a pool removed from the active index is still tearing down.
func TestProviderCloseJoinsAlreadyRetiringPools(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	pool := newWorkerPool(provider.Spec{Type: "example:already-retiring"}, executor.ProtocolV1, 1, nil)
	wantErr := errors.New("retiring pool shutdown failed")
	pool.teardownErr = wantErr
	r := New(nil)
	key := instanceKey("example:already-retiring", "", "")
	r.pools[key] = pool
	pool.onShutdown = func() {
		r.mu.Lock()
		delete(r.pools, key)
		r.retiring[key] = pool
		r.mu.Unlock()
		close(entered)
		<-release
	}
	poolDone := pool.beginShutdown(context.Background())
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("pool did not enter retirement")
	}

	closeDone := make(chan error, 1)
	closeCtx := &doneSignalContext{Context: context.Background(), doneCalled: make(chan struct{})}
	go func() { closeDone <- r.Close(closeCtx) }()
	select {
	case <-closeCtx.doneCalled:
	case <-time.After(time.Second):
		t.Fatal("Provider.Close did not begin waiting for retirement")
	}
	select {
	case err := <-closeDone:
		t.Fatalf("Provider.Close returned before retiring pool completed: %v", err)
	default:
	}
	close(release)
	select {
	case <-poolDone:
	case <-time.After(time.Second):
		t.Fatal("retiring pool did not finish")
	}
	select {
	case err := <-closeDone:
		if !errors.Is(err, wantErr) {
			t.Fatalf("Provider.Close error = %v, want retiring pool error", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Provider.Close did not join the already-retiring pool")
	}
}

// TestProviderStartRejectsReplacementAfterFailedPoolRetirement ensures that
// completed-but-failed teardown remains a fail-closed identity tombstone.
func TestProviderStartRejectsReplacementAfterFailedPoolRetirement(t *testing.T) {
	root := t.TempDir()
	entrypoint := filepath.Join(root, "runtime")
	if err := os.WriteFile(entrypoint, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}

	wantErr := errors.New("old worker containment could not be released")
	oldPool := newWorkerPool(
		provider.Spec{Type: "example:failed-retirement", Version: "1.0.0", Digest: "sha256:failed-retirement"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler),
	)
	oldPool.teardownErr = wantErr
	r := New(slog.New(slog.DiscardHandler))
	key := instanceKey("example:failed-retirement", "1.0.0", "sha256:failed-retirement")
	r.pools[key] = oldPool

	if err := oldPool.shutdown(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("old pool shutdown error = %v, want %v", err, wantErr)
	}

	var acquisitions atomic.Int32
	spec := provider.Spec{
		Type: "example:failed-retirement", Version: "1.0.0",
		Digest:   "sha256:failed-retirement",
		Protocol: executor.ProtocolV1, Entrypoint: entrypoint, RootDir: root,
		AcquireGenerationPin: func(context.Context) (io.Closer, error) {
			acquisitions.Add(1)
			return &countingGenerationPin{}, nil
		},
	}
	if _, err := r.Start(context.Background(), spec); !errors.Is(err, wantErr) {
		t.Fatalf("replacement Start error = %v, want previous shutdown error", err)
	}
	if got := acquisitions.Load(); got != 0 {
		t.Fatalf("generation-pin acquisitions after failed retirement = %d, want 0", got)
	}

	// A second attempt must observe the retained tombstone too; failed
	// retirement must not silently become retryable after the first rejection.
	if _, err := r.Start(context.Background(), spec); !errors.Is(err, wantErr) {
		t.Fatalf("second replacement Start error = %v, want previous shutdown error", err)
	}
	if got := acquisitions.Load(); got != 0 {
		t.Fatalf("generation-pin acquisitions after repeated failed retirement = %d, want 0", got)
	}
}

func TestPoolShutdownContinuesRecoverableContainmentRetriesAfterReturning(t *testing.T) {
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:async-containment-recovery"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin,
	)
	pool.containmentRecoveryInterval = 50 * time.Millisecond
	// Both synchronous retry rounds and the first asynchronous retry round
	// fail. Hold the following attempt so the recovering snapshot can be
	// asserted without racing the successful retry under scheduler load.
	releaseRetry := make(chan struct{})
	retryReleased := false
	defer func() {
		if !retryReleased {
			close(releaseRetry)
		}
	}()
	containment := &retryableWorkerContainment{failures: 6, blockAt: 7, release: releaseRetry}
	pool.mu.Lock()
	pool.workers = append(pool.workers, &worker{
		containment: containment,
		logger:      slog.New(slog.DiscardHandler),
		type_:       "example:async-containment-recovery",
		version:     "1.0.0",
		digest:      "sha256:async-containment-recovery",
	})
	pool.mu.Unlock()

	if err := pool.shutdown(context.Background()); err == nil {
		t.Fatal("shutdown unexpectedly hid the failed synchronous containment retries")
	}
	if got := pin.closeCount(); got != 0 {
		t.Fatalf("generation pin closed before asynchronous containment proof: %d", got)
	}
	foundRecovering := false
	for _, incident := range ProcessCleanupIncidents() {
		if incident.RuntimeType == "example:async-containment-recovery" {
			foundRecovering = incident.State == ProcessCleanupIncidentRecovering
		}
	}
	if !foundRecovering {
		t.Fatal("cleanup incident did not expose background recovery ownership")
	}
	if stats := ProcessCleanupIncidentsStats(); stats.Recovering == 0 {
		t.Fatalf("cleanup incident stats do not expose active recovery: %+v", stats)
	}

	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	stillRecovering := false
	for !stillRecovering {
		for _, incident := range ProcessCleanupIncidents() {
			if incident.RuntimeType == "example:async-containment-recovery" {
				stillRecovering = incident.State == ProcessCleanupIncidentRecovering &&
					incident.ContainmentAttempts == 6 && incident.ContainmentError != ""
			}
		}
		if stillRecovering {
			break
		}
		containment.mu.Lock()
		attempts := containment.attempts
		containment.mu.Unlock()
		select {
		case <-deadline.C:
			t.Fatalf("background recovery did not publish its failed retry round; attempts=%d", attempts)
		case <-ticker.C:
		}
	}
	if pin.closeCount() != 0 {
		t.Fatal("generation pin closed after a failed background retry round")
	}
	close(releaseRetry)
	retryReleased = true

	for pin.closeCount() == 0 {
		select {
		case <-deadline.C:
			containment.mu.Lock()
			attempts := containment.attempts
			containment.mu.Unlock()
			t.Fatalf("asynchronous containment recovery did not release the proven pin; attempts=%d", attempts)
		case <-ticker.C:
		}
	}
	containment.mu.Lock()
	attempts := containment.attempts
	containment.mu.Unlock()
	if attempts != 7 {
		t.Fatalf("containment close calls = %d, want six failed calls plus one asynchronous success", attempts)
	}
	if stats := ProcessCleanupIncidentsStats(); stats.Recovering != 0 || stats.Recovered == 0 {
		t.Fatalf("cleanup incident stats after recovery = %+v", stats)
	}
	for _, incident := range ProcessCleanupIncidents() {
		if incident.RuntimeType != "example:async-containment-recovery" {
			continue
		}
		if incident.State != ProcessCleanupIncidentRecovered ||
			!processCleanupIncidentResolved(incident) ||
			incident.ContainmentAttempts != 7 {
			t.Fatalf("asynchronously recovered incident = %+v", incident)
		}
		return
	}
	t.Fatal("asynchronous recovery incident was not retained")
}

func TestPoolLateReapRecoveryOwnsGenerationPinUntilExitProof(t *testing.T) {
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:late-reap-pin-recovery"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin,
	)
	id := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID: 424270, RuntimeType: "example:late-reap-pin-recovery",
		State:         ProcessCleanupIncidentAwaitingReap,
		ProcessReaped: false, DescendantsConfirmed: false,
		GenerationPinDescriptorClosed: false, SocketDirectoryRemoved: true,
		ContainmentClosed: true, ReapError: "wait timed out",
	})
	done := make(chan struct{})
	if !pool.startLateReapPinRecovery([]lateReapRecovery{{incidentID: id, done: done}}, nil) {
		t.Fatal("late-reap recovery ownership transfer failed")
	}
	if pin.closeCount() != 0 {
		t.Fatal("generation pin closed before late process exit proof")
	}
	foundRecovering := false
	for _, incident := range ProcessCleanupIncidents() {
		if incident.ID == id {
			foundRecovering = incident.State == ProcessCleanupIncidentRecoveringReap
		}
	}
	if !foundRecovering {
		t.Fatal("incident did not expose recovering-reap ownership")
	}

	updateProcessCleanupIncidentReapResult(id, true, true, nil)
	close(done)
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for pin.closeCount() == 0 {
		select {
		case <-deadline.C:
			t.Fatal("generation pin was not released after complete late-reap proof")
		case <-ticker.C:
		}
	}
	for _, incident := range ProcessCleanupIncidents() {
		if incident.ID == id {
			if incident.State != ProcessCleanupIncidentRecovered ||
				!processCleanupIncidentResolved(incident) ||
				!incident.GenerationPinDescriptorClosed {
				t.Fatalf("late-reap recovery incident = %+v", incident)
			}
			return
		}
	}
	t.Fatal("late-reap incident was not retained")
}

func TestPoolLateReapRecoveryQuarantinesPinWhenWaitFails(t *testing.T) {
	pin := &countingGenerationPin{}
	pool := newWorkerPool(
		provider.Spec{Type: "example:late-reap-pin-quarantine"},
		executor.ProtocolV1, 1, slog.New(slog.DiscardHandler), pin,
	)
	id := recordProcessCleanupIncident(ProcessCleanupIncident{
		PID: 424271, RuntimeType: "example:late-reap-pin-quarantine",
		State:                  ProcessCleanupIncidentAwaitingReap,
		SocketDirectoryRemoved: true, ContainmentClosed: true,
	})
	done := make(chan struct{})
	if !pool.startLateReapPinRecovery([]lateReapRecovery{{incidentID: id, done: done}}, nil) {
		t.Fatal("late-reap recovery ownership transfer failed")
	}
	waitErr := errors.New("wait completed without process state")
	updateProcessCleanupIncidentReapResult(id, false, false, waitErr)
	close(done)
	time.Sleep(10 * time.Millisecond)
	if pin.closeCount() != 0 {
		t.Fatal("generation pin released without authoritative process-reap proof")
	}
	for _, incident := range ProcessCleanupIncidents() {
		if incident.ID == id && (incident.State != ProcessCleanupIncidentFailed ||
			incident.ReapError != waitErr.Error()) {
			t.Fatalf("failed late-reap incident = %+v", incident)
		}
	}
}
