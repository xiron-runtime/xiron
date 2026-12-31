package modulelock

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestInstallationOrderIsDependencyFirstAndDeterministic(t *testing.T) {
	lock := New()
	lock.Modules["@acme/root"] = testLockedModule("1.0.0", map[string]string{"@acme/z": "^1.0.0", "@acme/a": "^1.0.0"})
	lock.Modules["@acme/z"] = testLockedModule("1.0.0", nil)
	lock.Modules["@acme/a"] = testLockedModule("1.0.0", nil)
	order, err := InstallationOrder(lock)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"@acme/a", "@acme/z", "@acme/root"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
}

func TestInstallLockedGraphResolvesOnlyExactSelectionsInDependencyOrder(t *testing.T) {
	lock := New()
	lock.Modules["@acme/root"] = testLockedModule("2.0.0", map[string]string{"@acme/base": "^1.0.0"})
	lock.Modules["@acme/base"] = testLockedModule("1.4.0", nil)
	var calls []string
	sentinel := errors.New("offline archive unavailable")
	installed, err := InstallLockedGraph(context.Background(), lock, InstallOptions{}, func(_ context.Context, id string, module Module) (string, error) {
		calls = append(calls, id+"@"+module.Version)
		if id == "@acme/root" {
			return "", sentinel
		}
		return "base.tar", nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("error = %v, want resolver failure", err)
	}
	if !reflect.DeepEqual(calls, []string{"@acme/base@1.4.0", "@acme/root@2.0.0"}) {
		t.Fatalf("resolver calls = %v", calls)
	}
	if len(installed) != 0 {
		t.Fatalf("unexpected installed results: %+v", installed)
	}
}

func TestInstallLockedGraphHonorsCancellationBeforeResolving(t *testing.T) {
	lock := New()
	lock.Modules["@acme/app"] = testLockedModule("1.0.0", nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	installed, err := InstallLockedGraph(ctx, lock, InstallOptions{}, func(context.Context, string, Module) (string, error) {
		called = true
		return "", nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
	if called || len(installed) != 0 {
		t.Fatalf("resolver called=%v, installed=%v", called, installed)
	}
}

func testLockedModule(version string, dependencies map[string]string) Module {
	if dependencies == nil {
		dependencies = map[string]string{}
	}
	return Module{
		Requested:    version,
		Version:      version,
		Source:       Source{Type: "local", Identity: "local:test/module@" + version},
		Archive:      Digest{SHA256: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		Manifest:     Digest{SHA256: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
		Dependencies: dependencies,
		Executors: map[string]Executor{"core": {
			Protocol:  "xiron/executor/v1",
			Runtime:   "process",
			Artifacts: map[string]string{"linux-amd64": "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},
		}},
	}
}
