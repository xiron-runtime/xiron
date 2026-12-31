//go:build linux

package process

import (
	"bufio"
	"context"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestCommandCancellationKillsProcessGroupDescendants(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", "sleep 60 & echo $!; wait")
	configureProcessCommand(cmd)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		_ = killProcessTree(cmd.Process)
		_ = cmd.Wait()
		t.Fatalf("read descendant pid: %v", err)
	}
	descendantPID, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		_ = killProcessTree(cmd.Process)
		_ = cmd.Wait()
		t.Fatalf("parse descendant pid %q: %v", line, err)
	}

	cancel()
	if err := cmd.Wait(); err == nil {
		t.Fatal("CommandContext.Wait() error = nil after cancellation")
	}

	assertProcessStopped(t, descendantPID)
}

func TestKillProcessTreeIsIdempotentAfterExit(t *testing.T) {
	cmd := exec.CommandContext(context.Background(), "/bin/sh", "-c", "exit 0")
	configureProcessCommand(cmd)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := killProcessTree(cmd.Process); err != nil {
		t.Fatalf("killProcessTree after exit: %v", err)
	}
}

func TestKillProcessTreeTerminatesKnownDescendantsAfterLeaderExit(t *testing.T) {
	cmd := exec.CommandContext(context.Background(), "/bin/sh", "-c", "sleep 60 & echo $!; exit 0")
	configureProcessCommand(cmd)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		_ = killProcessTree(cmd.Process)
		_ = cmd.Wait()
		t.Fatalf("read descendant PID: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		_ = killProcessTree(cmd.Process)
		_ = cmd.Wait()
		t.Fatalf("parse descendant PID %q: %v", line, err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("wait for exited worker leader: %v", err)
	}
	if !processIsRunning(pid) {
		t.Fatalf("descendant %d unexpectedly exited with worker leader", pid)
	}
	if err := killProcessTree(cmd.Process); err != nil {
		t.Fatalf("terminate descendants after worker leader exit: %v", err)
	}
	assertProcessStopped(t, pid)
}

func TestWaitWorkerDescendantsConfirmsProcessGroupExit(t *testing.T) {
	cmd := exec.CommandContext(context.Background(), "/bin/sh", "-c", "sleep 60 & echo $!; exit 0")
	configureProcessCommand(cmd)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		_ = killProcessTree(cmd.Process)
		_ = cmd.Wait()
		t.Fatalf("read descendant PID: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		_ = killProcessTree(cmd.Process)
		_ = cmd.Wait()
		t.Fatalf("parse descendant PID %q: %v", line, err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("wait for worker leader: %v", err)
	}
	if err := waitWorkerDescendants(cmd.Process, 40*time.Millisecond); err == nil {
		t.Fatal("waitWorkerDescendants succeeded while a descendant remained in the process group")
	}
	if err := killProcessTree(cmd.Process); err != nil {
		t.Fatalf("terminate worker descendants: %v", err)
	}
	if err := waitWorkerDescendants(cmd.Process, time.Second); err != nil {
		t.Fatalf("wait for worker descendants: %v", err)
	}
	assertProcessStopped(t, pid)
}

func TestWaitWorkerDescendantsHonorsCanceledContext(t *testing.T) {
	cmd := exec.CommandContext(context.Background(), "/bin/sh", "-c", "sleep 60 & echo $!; exit 0")
	configureProcessCommand(cmd)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		_ = killProcessTree(cmd.Process)
		_ = cmd.Wait()
		t.Fatalf("read descendant PID: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		_ = killProcessTree(cmd.Process)
		_ = cmd.Wait()
		t.Fatalf("parse descendant PID %q: %v", line, err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("wait for worker leader: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := waitWorkerDescendantsContext(ctx, cmd.Process, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitWorkerDescendantsContext error = %v, want context.Canceled", err)
	}
	if !processIsRunning(pid) {
		t.Fatalf("descendant %d unexpectedly exited before cleanup", pid)
	}
	if err := killProcessTree(cmd.Process); err != nil {
		t.Fatalf("terminate worker descendants: %v", err)
	}
	if err := waitWorkerDescendants(cmd.Process, time.Second); err != nil {
		t.Fatalf("wait for worker descendants after termination: %v", err)
	}
	assertProcessStopped(t, pid)
}

func TestLegacyTimeoutKillsProcessGroupDescendants(t *testing.T) {
	pidFile := t.TempDir() + "/descendant.pid"
	script := t.TempDir() + "/runtime.sh"
	body := "#!/bin/sh\nsleep 60 &\necho $! > '" + pidFile + "'\nwait\n"
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}

	legacy := &legacyInstance{
		type_:      "example:legacy",
		version:    "1.0.0",
		entrypoint: script,
		protocol:   "test-json",
		timeout:    100 * time.Millisecond,
	}
	if _, err := legacy.Execute(context.Background(), nil); err == nil {
		t.Fatal("legacy Execute succeeded; want timeout")
	}

	pidBytes, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("read descendant pid file: %v", err)
	}
	descendantPID, err := strconv.Atoi(strings.TrimSpace(string(pidBytes)))
	if err != nil {
		t.Fatalf("parse descendant pid: %v", err)
	}
	assertProcessStopped(t, descendantPID)
}

func assertProcessStopped(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		// A killed orphan can briefly remain as a zombie until init reaps it.
		if state, readErr := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat"); readErr == nil {
			fields := strings.Fields(string(state))
			if len(fields) > 2 && fields[2] == "Z" {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("descendant process %d survived process-group cancellation", pid)
}

// TestAbruptParentExitDoesNotTerminateWorkerProcessGroup records the current
// containment boundary: a worker process group survives when its parent exits.
// The test is deliberately a passing negative conformance test and always
// cleans up the worker group it creates.
func TestAbruptParentExitDoesNotTerminateWorkerProcessGroup(t *testing.T) {
	dir := t.TempDir()
	workerPIDFile := dir + "/worker-pid"
	descendantPIDFile := dir + "/descendant-pid"

	// setsid gives the worker a process group and session independent of the
	// parent shell. The parent shell publishes both PIDs before waiting.
	script := `setsid /bin/sh -c 'sleep 60 & child=$!; printf "%s\\n" "$child" > "$DESCENDANT_PID_FILE.tmp"; mv "$DESCENDANT_PID_FILE.tmp" "$DESCENDANT_PID_FILE"; wait' & worker=$!; printf "%s\\n" "$worker" > "$WORKER_PID_FILE.tmp"; mv "$WORKER_PID_FILE.tmp" "$WORKER_PID_FILE"; wait`
	parent := exec.CommandContext(context.Background(), "/bin/sh", "-c", script)
	parent.Env = append(os.Environ(),
		"WORKER_PID_FILE="+workerPIDFile,
		"DESCENDANT_PID_FILE="+descendantPIDFile,
	)
	configureProcessCommand(parent)
	if err := parent.Start(); err != nil {
		t.Fatalf("start parent helper: %v", err)
	}

	var workerPID, descendantPID int
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		workerBytes, workerErr := os.ReadFile(workerPIDFile)
		descendantBytes, descendantErr := os.ReadFile(descendantPIDFile)
		if workerErr == nil && descendantErr == nil {
			workerPID, workerErr = strconv.Atoi(strings.TrimSpace(string(workerBytes)))
			descendantPID, descendantErr = strconv.Atoi(strings.TrimSpace(string(descendantBytes)))
			if workerErr != nil || descendantErr != nil {
				_ = parent.Process.Kill()
				_ = parent.Wait()
				t.Fatalf("parse published process ids: worker=%q (%v), descendant=%q (%v)", workerBytes, workerErr, descendantBytes, descendantErr)
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if workerPID == 0 || descendantPID == 0 {
		_ = parent.Process.Kill()
		_ = parent.Wait()
		t.Fatalf("worker process group did not publish its pids (worker file error: %v, descendant file error: %v)", fileExists(workerPIDFile), fileExists(descendantPIDFile))
	}

	t.Cleanup(func() {
		_ = syscall.Kill(-workerPID, syscall.SIGKILL)
		_ = parent.Process.Kill()
		_ = parent.Wait()
	})

	if err := parent.Process.Kill(); err != nil {
		t.Fatalf("kill parent helper: %v", err)
	}
	_ = parent.Wait()

	time.Sleep(50 * time.Millisecond)
	if !processIsRunning(workerPID) {
		t.Fatalf("worker process %d unexpectedly exited with its parent", workerPID)
	}
	if !processIsRunning(descendantPID) {
		t.Fatalf("worker descendant %d unexpectedly exited with its parent", descendantPID)
	}
}

func fileExists(path string) error {
	_, err := os.Stat(path)
	return err
}

func processIsRunning(pid int) bool {
	if err := syscall.Kill(pid, 0); err != nil {
		return false
	}
	state, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return true
	}
	fields := strings.Fields(string(state))
	return len(fields) < 3 || fields[2] != "Z"
}
