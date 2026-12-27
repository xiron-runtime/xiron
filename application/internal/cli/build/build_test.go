package build

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/xiron-runtime/xiron/application/compiler/manifest"
	"github.com/xiron-runtime/xiron/application/config"
	"github.com/xiron-runtime/xiron/application/executor"
	"github.com/xiron-runtime/xiron/application/internal/artifact"
	"github.com/xiron-runtime/xiron/application/modulelock"
	"github.com/xiron-runtime/xiron/application/project"
	executorrt "github.com/xiron-runtime/xiron/shared/types/executor"
)

func testConfig() config.Config {
	return config.Config{
		Executors: config.ExecutorsConfig{
			DefaultRegistries: []string{"local"},
			Registries: []config.ExecutorRegistry{
				{Name: "local", URL: "./executors"},
			},
		},
		Runtime: config.RuntimeConfig{
			Execution: config.ExecutionConfig{Mode: "wait", Timeout: "30m"},
			Workers:   config.WorkerConfig{Min: 1, Max: 4},
		},
		Inspector: config.InspectorConfig{Enabled: true, Address: "127.0.0.1:7433"},
	}
}

func testM() *manifest.Assembly {
	return &manifest.Assembly{
		Capabilities: []manifest.Capability{
			{
				Name: "hello",
				Executor: manifest.ExecutorSpec{
					Name:     "example:echo",
					Version:  "^1.0.0",
					Registry: "local",
				},
			},
		},
	}
}

// TestBuildCommandExposesForceFlag pins the explicit `xiron build --force`
// surface. The same flag set is read by Handler, so a registered flag is what
// makes --force reach the build pipeline.
func TestBuildCommandExposesForceFlag(t *testing.T) {
	cmd := New()
	flag := cmd.Flags().Lookup("force")
	if flag == nil {
		t.Fatal("`xiron build` has no explicit --force flag")
	}
	if flag.DefValue != "false" {
		t.Errorf("--force default = %q, want false", flag.DefValue)
	}
	if err := cmd.Flags().Set("force", "true"); err != nil {
		t.Fatalf("set --force: %v", err)
	}
	forced, err := cmd.Flags().GetBool("force")
	if err != nil || !forced {
		t.Fatalf("GetBool(force) = %v, %v; want true", forced, err)
	}
}

func TestBuildExecutionConfigurations(t *testing.T) {
	ec := buildExecutionConfigurations(testConfig(), testM())

	if len(ec.ExecutorRegistries) != 1 || ec.ExecutorRegistries[0].Name != "local" {
		t.Fatalf("registries = %#v, want the configured local registry", ec.ExecutorRegistries)
	}
	if ec.Runtime.Execution.Mode != "wait" || ec.Runtime.Execution.Timeout != "30m" {
		t.Errorf("runtime = %#v, want mode/execution from config", ec.Runtime.Execution)
	}
	if ec.Runtime.Workers.Max != 4 {
		t.Errorf("workers = %#v, want config max 4", ec.Runtime.Workers)
	}
	if !ec.Inspector.Enabled {
		t.Errorf("inspector = %#v, want enabled from config", ec.Inspector)
	}
	if len(ec.ExecutorRequirements) != 1 {
		t.Fatalf("requirements = %d, want 1 indexed from manifest capabilities", len(ec.ExecutorRequirements))
	}
	if req := ec.ExecutorRequirements[0]; req.Name != "example:echo" || req.Capabilities[0] != "hello" {
		t.Errorf("requirement = %#v, want example:echo for hello", req)
	}
}

// A selective `xiron build --assembly X` must reuse the previously built entry
// for an unrelated Assembly Y rather than rebuild it, so Y's manifest and frozen
// executor set are preserved unchanged. This is the decision that
// makes independent rebuilds possible.
func TestCarryForwardReusesUnselectedAssembly(t *testing.T) {
	prior := project.AssemblyBuild{
		Name:         "y",
		ManifestPath: ".xiron/assemblies/y/manifest.json",
		Fingerprint:  "fp-y",
	}
	record := &project.BuildRecord{Assemblies: []project.AssemblyBuild{prior}}

	got, ok := carryForward(record, "y")
	if !ok {
		t.Fatal("carryForward did not reuse the previously built Assembly")
	}
	if !reflect.DeepEqual(got, prior) {
		t.Errorf("carryForward = %#v, want the prior entry unchanged", got)
	}
}

// With no prior build, or no prior entry for the Assembly, there is nothing to
// carry forward and the Assembly must be built so the record stays complete.
func TestCarryForwardMissesAreRebuilt(t *testing.T) {
	if _, ok := carryForward(nil, "y"); ok {
		t.Error("carryForward reused an entry from a nil record")
	}

	record := &project.BuildRecord{Assemblies: []project.AssemblyBuild{{Name: "x"}}}
	if _, ok := carryForward(record, "y"); ok {
		t.Error("carryForward reused an entry for an Assembly with no prior build")
	}
}

// writeFrozenInstalledRuntime places an installed artifact in the store and returns
// the matching entry from a prior build record. No local source root is created:
// the installed artifact is the only source a frozen build can use.
func writeFrozenInstalledRuntime(t *testing.T, storeDir, typ, version, registry string) executorrt.ResolvedExecutor {
	t.Helper()
	typePath, err := executorrt.TypePath(typ)
	if err != nil {
		t.Fatal(err)
	}
	stage := t.TempDir()
	manifestPath := filepath.Join(stage, executorrt.ManifestFile)
	manifest := fmt.Sprintf("{\"apiVersion\":\"xiron/v1\",\"kind\":\"Executor\",\"metadata\":{\"name\":%q,\"version\":%q},\"runtime\":{\"type\":\"process\",\"entrypoint\":\"run.sh\"},\"capabilities\":[\"echo\"]}", typ, version)
	if err := os.WriteFile(manifestPath, []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage, "run.sh"), []byte("#!/bin/sh\necho frozen\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	digest, err := artifact.DigestTree(stage)
	if err != nil {
		t.Fatalf("digest frozen artifact: %v", err)
	}
	dir := filepath.Join(storeDir, filepath.FromSlash(typePath), version, strings.TrimPrefix(digest, "sha256:"))
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(stage, dir); err != nil {
		t.Fatal(err)
	}
	manifestPath = filepath.Join(dir, executorrt.ManifestFile)
	runtime := executor.RuntimeSpec{Type: executorrt.RuntimeKindProcess, Entrypoint: "run.sh"}
	record := executor.InstallRecord{
		Type:         typ,
		Version:      version,
		Digest:       digest,
		Registry:     registry,
		RootDir:      dir,
		ManifestPath: manifestPath,
		Runtime:      runtime,
	}
	if err := executor.WriteInstallRecord(filepath.Join(dir, executorrt.InstallFile), record); err != nil {
		t.Fatal(err)
	}
	return executorrt.ResolvedExecutor{
		Type:            typ,
		ResolvedVersion: version,
		Registry:        registry,
		Digest:          record.Digest,
		Runtime: executorrt.RuntimeInfo{
			Type:       runtime.Type,
			Entrypoint: runtime.Entrypoint,
		},
	}
}

func frozenTestConfig(root string) config.Config {
	cfg := testConfig()
	cfg.ProjectDir = root
	cfg.Executors.Registries = nil
	cfg.Executors.LocalRoots = nil
	cfg.Executors.StoreDir = filepath.Join(root, "store")
	cfg.Executors.DefaultRegistries = []string{"local"}
	return cfg
}

// A frozen rebuild has no local sources, so its floating requirement must be
// pinned to the exact version already resolved by the current build record.
func TestResolveFrozenExecutorsUsesInstalledArtifactWhenRegistryUnavailable(t *testing.T) {
	root := t.TempDir()
	cfg := frozenTestConfig(root)
	frozen := writeFrozenInstalledRuntime(t, cfg.Executors.StoreDir, "example:echo", "1.0.0", "local")
	requirements := []manifest.ExecutorRequirement{{Name: "example:echo"}}

	got, err := resolveFrozenExecutors(context.Background(), cfg, requirements, []executorrt.ResolvedExecutor{frozen}, nil)
	if err != nil {
		t.Fatalf("resolve frozen executors: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("resolved %d executors, want 1: %#v", len(got), got)
	}
	if got[0].ResolvedVersion != "1.0.0" {
		t.Errorf("resolved version = %q, want the frozen 1.0.0 artifact", got[0].ResolvedVersion)
	}
	if got[0].RequestedVersion != "" {
		t.Errorf("requested version = %q, want the author's floating requirement", got[0].RequestedVersion)
	}
	if got[0].Digest != frozen.Digest {
		t.Errorf("digest = %q, want the installed artifact digest %q", got[0].Digest, frozen.Digest)
	}
}

// Reusing a frozen artifact must not hide a registry that was never configured
// or that differs from the one named by the previous build record.
func TestResolveFrozenExecutorsUnconfiguredRegistryStillErrors(t *testing.T) {
	root := t.TempDir()
	cfg := frozenTestConfig(root)
	requirements := []manifest.ExecutorRequirement{{Name: "example:echo", Registry: "local"}}

	cases := []struct {
		name  string
		prior []executorrt.ResolvedExecutor
	}{
		{name: "no prior build"},
		{name: "prior build from another registry", prior: []executorrt.ResolvedExecutor{{
			Type: "example:echo", ResolvedVersion: "1.0.0", Registry: "github",
		}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := resolveFrozenExecutors(context.Background(), cfg, requirements, tc.prior, nil)
			if err == nil {
				t.Fatal("resolution succeeded with an unconfigured registry")
			}
			if !strings.Contains(err.Error(), `executor registry not configured: "local"`) {
				t.Errorf("error = %q, want an unconfigured local registry error", err)
			}
		})
	}
}

func TestRestoreLockedModulesSkipsProjectsWithoutDependencies(t *testing.T) {
	if err := restoreLockedModules(context.Background(), t.TempDir(), config.Config{}); err != nil {
		t.Fatalf("restore without Module dependencies: %v", err)
	}
}

func TestRestoreLockedModulesRequiresConsistentLockBeforeRegistryAccess(t *testing.T) {
	root := t.TempDir()
	cfg := config.Config{Modules: config.ModulesConfig{Dependencies: map[string]string{"@acme/app": "^1.0.0"}}}
	if err := restoreLockedModules(context.Background(), root, cfg); err == nil || !strings.Contains(err.Error(), "read project Module lock") {
		t.Fatalf("missing lock error = %v", err)
	}
	lock := modulelock.New()
	lock.Modules["@acme/app"] = modulelock.Module{
		Requested:    "^1.0.0",
		Version:      "1.2.0",
		Source:       modulelock.Source{Type: "local", Identity: "local:workspace/@acme/app@1.2.0"},
		Archive:      modulelock.Digest{SHA256: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		Manifest:     modulelock.Digest{SHA256: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
		Dependencies: map[string]string{},
		Executors: map[string]modulelock.Executor{"core": {
			Protocol:  "xiron/executor/v1",
			Runtime:   "process",
			Artifacts: map[string]string{"linux-amd64": "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},
		}},
	}
	if err := modulelock.WriteFileAtomic(filepath.Join(root, modulelock.FileName), lock); err != nil {
		t.Fatalf("write fixture lock: %v", err)
	}
	if err := restoreLockedModules(context.Background(), root, cfg); err == nil || !strings.Contains(err.Error(), "no modules.registries") {
		t.Fatalf("missing registry error = %v", err)
	}
	cfg.Modules.Dependencies["@acme/app"] = "^2.0.0"
	if err := restoreLockedModules(context.Background(), root, cfg); err == nil || !strings.Contains(err.Error(), "does not satisfy") {
		t.Fatalf("stale lock error = %v", err)
	}
}
