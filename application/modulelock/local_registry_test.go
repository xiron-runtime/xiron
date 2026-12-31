package modulelock

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeLocalModule(t *testing.T, root, id, version string) string {
	t.Helper()
	scope, name, _ := strings.Cut(strings.TrimPrefix(id, "@"), "/")
	dir := filepath.Join(root, "@"+scope, name, version)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	archive := []byte("immutable module archive " + version)
	if err := os.WriteFile(filepath.Join(dir, localArchiveFile(name)), archive, 0o644); err != nil {
		t.Fatal(err)
	}
	artifact := sha256.Sum256([]byte("executor " + version))
	manifest := fmt.Sprintf(`{"apiVersion":"xiron/module/v1","kind":"module","metadata":{"name":%q,"version":%q},"exports":{"run":{"input":"Input","output":"Output"}},"dependencies":{},"executors":{"core":{"artifacts":{"linux-amd64":{"path":"core","sha256":"sha256:%s"}},"runtime":{"kind":"process","protocol":"xiron/executor/v1","transport":"stdio-json","entrypoint":"core"}}}}`, id, version, hex.EncodeToString(artifact[:]))
	if err := os.WriteFile(filepath.Join(dir, LocalManifestFile), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestLocalRegistryLoadsPackagedCandidatesAndResolvesOffline(t *testing.T) {
	root := t.TempDir()
	writeLocalModule(t, root, "@acme/app", "1.0.0")
	writeLocalModule(t, root, "@acme/app", "1.2.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	candidates, err := registry.Candidates(context.Background(), "@acme/app")
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 2 {
		t.Fatalf("got %d candidates", len(candidates))
	}
	for _, candidate := range candidates {
		if candidate.Module.Source.Type != "local" || candidate.Module.Source.Identity == "" || !validDigest(candidate.Module.Archive.SHA256) || !validDigest(candidate.Module.Manifest.SHA256) {
			t.Fatalf("invalid local candidate metadata: %#v", candidate.Module)
		}
	}
	lock, err := (&Resolver{Provider: registry}).Resolve(context.Background(), map[string]Requirement{"@acme/app": {Version: "^1.0.0"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := lock.Modules["@acme/app"].Version; got != "1.2.0" {
		t.Fatalf("resolved version = %s", got)
	}
}

func TestLocalRegistryRejectsSymlinkedReleaseAndArchive(t *testing.T) {
	root := t.TempDir()
	dir := writeLocalModule(t, root, "@acme/app", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(dir, localArchiveFile("app"))
	if err := os.Remove(archive); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "archive")
	if err := os.WriteFile(target, []byte("external"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, archive); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := registry.Candidates(context.Background(), "@acme/app"); err == nil {
		t.Fatal("symlinked archive must be rejected")
	}
}

func TestLocalRegistryRejectsManifestIdentityMismatchAndMissingModule(t *testing.T) {
	root := t.TempDir()
	dir := writeLocalModule(t, root, "@acme/app", "1.0.0")
	if err := os.WriteFile(filepath.Join(dir, LocalManifestFile), []byte(`{"apiVersion":"xiron/module/v1","kind":"module","metadata":{"name":"@acme/other","version":"1.0.0"},"exports":{"run":{"input":"Input","output":"Output"}},"dependencies":{},"executors":{"core":{}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Candidates(context.Background(), "@acme/app"); err == nil {
		t.Fatal("manifest identity mismatch must fail")
	}
	if _, err := registry.Candidates(context.Background(), "@acme/missing"); !errors.Is(err, ErrRegistryNotFound) {
		t.Fatalf("missing Module error = %v", err)
	}
}

func TestLocalRegistryHonorsCanceledContext(t *testing.T) {
	root := t.TempDir()
	writeLocalModule(t, root, "@acme/app", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := registry.Candidates(ctx, "@acme/app"); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
}

func TestLocalRegistryRejectsUnsafeArtifactMetadata(t *testing.T) {
	tests := []struct {
		name    string
		replace func(string) string
	}{
		{
			name:    "path traversal",
			replace: func(value string) string { return strings.Replace(value, `"path":"core"`, `"path":"../outside"`, 1) },
		},
		{
			name:    "absolute path",
			replace: func(value string) string { return strings.Replace(value, `"path":"core"`, `"path":"/outside"`, 1) },
		},
		{
			name:    "missing runtime transport",
			replace: func(value string) string { return strings.Replace(value, `,"transport":"stdio-json"`, "", 1) },
		},
		{
			name: "invalid runtime transport",
			replace: func(value string) string {
				return strings.Replace(value, `"transport":"stdio-json"`, `"transport":"custom"`, 1)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			dir := writeLocalModule(t, root, "@acme/app", "1.0.0")
			path := filepath.Join(dir, LocalManifestFile)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			updated := test.replace(string(data))
			if updated == string(data) {
				t.Fatal("test mutation did not change manifest")
			}
			if err := os.WriteFile(path, []byte(updated), 0o644); err != nil {
				t.Fatal(err)
			}
			registry, err := NewLocalRegistry("workspace", root)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := registry.Candidates(context.Background(), "@acme/app"); err == nil {
				t.Fatal("invalid artifact/runtime metadata was accepted")
			}
		})
	}
}

func TestLocalRegistryArchivePathRequiresLockedProvenanceAndDigest(t *testing.T) {
	root := t.TempDir()
	writeLocalModule(t, root, "@acme/app", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	candidates, err := registry.Candidates(context.Background(), "@acme/app")
	if err != nil {
		t.Fatal(err)
	}
	module := candidates[0].Module
	path, err := registry.ArchivePath(context.Background(), "@acme/app", module)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	module.Source.Identity = "local:other/@acme/app@1.0.0"
	if _, err := registry.ArchivePath(context.Background(), "@acme/app", module); !errors.Is(err, ErrInvalidLock) {
		t.Fatalf("foreign source error = %v", err)
	}
	module = candidates[0].Module
	if err := os.WriteFile(path, []byte("changed archive"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.ArchivePath(context.Background(), "@acme/app", module); !errors.Is(err, ErrIntegrityConflict) {
		t.Fatalf("changed archive error = %v", err)
	}
}

func TestLocalRegistryArchivePathRejectsSymlinkedAncestors(t *testing.T) {
	for _, ancestor := range []string{"registry root", "scope", "Module"} {
		t.Run(ancestor, func(t *testing.T) {
			parent := t.TempDir()
			root := filepath.Join(parent, "registry")
			writeLocalModule(t, root, "@acme/app", "1.0.0")
			registry, err := NewLocalRegistry("workspace", root)
			if err != nil {
				t.Fatal(err)
			}
			candidates, err := registry.Candidates(context.Background(), "@acme/app")
			if err != nil {
				t.Fatal(err)
			}
			module := candidates[0].Module

			outside := filepath.Join(parent, "outside")
			switch ancestor {
			case "registry root":
				if err := os.Rename(root, outside); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, root); err != nil {
					t.Skipf("symlinks unavailable: %v", err)
				}
			case "scope":
				if err := os.MkdirAll(outside, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(filepath.Join(root, "@acme"), filepath.Join(parent, "scope-original")); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(filepath.Join(parent, "scope-original"), filepath.Join(root, "@acme")); err != nil {
					t.Skipf("symlinks unavailable: %v", err)
				}
			case "Module":
				if err := os.Rename(filepath.Join(root, "@acme", "app"), outside); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, filepath.Join(root, "@acme", "app")); err != nil {
					t.Skipf("symlinks unavailable: %v", err)
				}
			}
			if _, err := registry.ArchivePath(context.Background(), "@acme/app", module); err == nil {
				t.Fatalf("ArchivePath accepted a symlinked %s ancestor", ancestor)
			}
		})
	}
}

func TestLocalRegistryCandidatesRejectsReplacedRegistryRoot(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "registry")
	writeLocalModule(t, root, "@acme/app", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(parent, "outside")
	if err := os.Rename(root, outside); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, root); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := registry.Candidates(context.Background(), "@acme/app"); err == nil {
		t.Fatal("Candidates accepted a registry root replaced by a symlink")
	}
}

func TestLocalRegistryArchivePathRejectsInvalidLockedVersion(t *testing.T) {
	root := t.TempDir()
	writeLocalModule(t, root, "@acme/app", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	candidates, err := registry.Candidates(context.Background(), "@acme/app")
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{"../../outside", "not-semver", "01.0.0"} {
		t.Run(version, func(t *testing.T) {
			module := candidates[0].Module
			module.Version = version
			module.Source.Identity = "local:workspace/@acme/app@" + version
			if _, err := registry.ArchivePath(context.Background(), "@acme/app", module); !errors.Is(err, ErrInvalidLock) {
				t.Fatalf("ArchivePath error = %v, want ErrInvalidLock", err)
			}
		})
	}
}

func TestLocalRegistryCandidatesRejectsSymlinkedReleaseDirectory(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "registry")
	dir := writeLocalModule(t, root, "@acme/app", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(parent, "release-original")
	if err := os.Rename(dir, outside); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, dir); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := registry.Candidates(context.Background(), "@acme/app"); err == nil {
		t.Fatal("Candidates accepted a release directory replaced by a symlink")
	}
}

func TestLocalRegistryArchivePathRejectsSymlinkedReleaseDirectory(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "registry")
	dir := writeLocalModule(t, root, "@acme/app", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	candidates, err := registry.Candidates(context.Background(), "@acme/app")
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(parent, "release-original")
	if err := os.Rename(dir, outside); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, dir); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := registry.ArchivePath(context.Background(), "@acme/app", candidates[0].Module); err == nil {
		t.Fatal("ArchivePath accepted a release directory replaced by a symlink")
	}
}

func TestLocalRegistryBoundsReleaseEnumeration(t *testing.T) {
	root := t.TempDir()
	moduleRoot := filepath.Join(root, "@acme", "app")
	if err := os.MkdirAll(moduleRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= maxLocalReleases; i++ {
		version := fmt.Sprintf("1.%d.0", i)
		if err := os.Mkdir(filepath.Join(moduleRoot, version), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Candidates(context.Background(), "@acme/app"); !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Candidates error = %v, want ErrResolutionLimit", err)
	}
}

func TestLocalRegistryBoundsAggregateArchiveVerification(t *testing.T) {
	root := t.TempDir()
	writeLocalModule(t, root, "@acme/app", "1.0.0")
	writeLocalModule(t, root, "@acme/app", "1.1.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	budget := int64(len("immutable module archive 1.0.0"))
	if _, err := registry.candidatesWithArchiveBudget(context.Background(), "@acme/app", budget); !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Candidates error = %v, want ErrResolutionLimit", err)
	}
}

func TestResolverBoundsAggregateLocalArchiveVerificationAcrossModules(t *testing.T) {
	root := t.TempDir()
	writeLocalModule(t, root, "@acme/a", "1.0.0")
	writeLocalModule(t, root, "@acme/b", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	firstArchiveBytes := int64(len("immutable module archive 1.0.0"))
	_, err = (&Resolver{Provider: registry}).resolveWithArchiveBudget(context.Background(), map[string]Requirement{
		"@acme/a": {Version: "1.0.0"},
		"@acme/b": {Version: "1.0.0"},
	}, nil, firstArchiveBytes)
	if !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Resolve error = %v, want ErrResolutionLimit for aggregate local archive budget", err)
	}
}

func TestLocalRegistryBoundsAggregateManifestMetadata(t *testing.T) {
	root := t.TempDir()
	writeLocalModule(t, root, "@acme/app", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), localManifestBudgetKey{}, newLocalManifestBudget(1))
	if _, err := registry.Candidates(ctx, "@acme/app"); !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Candidates error = %v, want ErrResolutionLimit for aggregate manifest budget", err)
	}
}

func TestLocalRegistrySharesManifestBudgetAcrossQueries(t *testing.T) {
	root := t.TempDir()
	writeLocalModule(t, root, "@acme/a", "1.0.0")
	writeLocalModule(t, root, "@acme/b", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(root, "@acme", "a", "1.0.0", LocalManifestFile)
	info, err := os.Stat(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), localManifestBudgetKey{}, newLocalManifestBudget(info.Size()))
	if _, err := registry.Candidates(ctx, "@acme/a"); err != nil {
		t.Fatalf("first Candidates error = %v", err)
	}
	if _, err := registry.Candidates(ctx, "@acme/b"); !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("second Candidates error = %v, want shared ErrResolutionLimit", err)
	}
}

func TestLocalRegistryRejectsManifestLargerThanRemainingAggregateBudget(t *testing.T) {
	root := t.TempDir()
	dir := writeLocalModule(t, root, "@acme/app", "1.0.0")
	manifestPath := filepath.Join(dir, LocalManifestFile)
	info, err := os.Stat(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), localManifestBudgetKey{}, newLocalManifestBudget(info.Size()-1))
	if _, err := registry.Candidates(ctx, "@acme/app"); !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Candidates error = %v, want ErrResolutionLimit", err)
	}
}
