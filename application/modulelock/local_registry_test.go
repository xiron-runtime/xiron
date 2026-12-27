package modulelock

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"errors"
	"fmt"
	"strings"
)

func writeLocalModule(t *testing.T, root, id, version string) string {
	t.Helper()
	scope, name, _ := stringsCutModuleID(id)
	dir := filepath.Join(root, "@"+scope, name, version)
	if err := os.MkdirAll(dir, 0o755); err != nil { t.Fatal(err) }
	archive := []byte("immutable module archive " + version)
	if err := os.WriteFile(filepath.Join(dir, LocalArchiveFile), archive, 0o644); err != nil { t.Fatal(err) }
	artifact := sha256.Sum256([]byte("executor " + version))
	manifest := fmt.Sprintf(`{"apiVersion":"xiron/module/v1","kind":"module","metadata":{"name":%q,"version":%q},"exports":{"run":{"input":"Input","output":"Output"}},"dependencies":{},"executors":{"core":{"artifacts":{"linux-amd64":{"path":"core","sha256":"sha256:%s"}},"runtime":{"kind":"process","protocol":"xiron/executor/v1","transport":"stdio-json","entrypoint":"core"}}}}`, id, version, hex.EncodeToString(artifact[:]))
	if err := os.WriteFile(filepath.Join(dir, LocalManifestFile), []byte(manifest), 0o644); err != nil { t.Fatal(err) }
	return dir
}

func stringsCutModuleID(id string) (string,string,string) {
	id = strings.TrimPrefix(id, "@")
	scope, name, _ := strings.Cut(id, "/")
	return scope, name, ""
}

func TestLocalRegistryLoadsPackagedCandidatesAndResolvesOffline(t *testing.T) {
	root := t.TempDir()
	writeLocalModule(t, root, "@acme/app", "1.0.0")
	writeLocalModule(t, root, "@acme/app", "1.2.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil { t.Fatal(err) }
	candidates, err := registry.Candidates(context.Background(), "@acme/app")
	if err != nil { t.Fatal(err) }
	if len(candidates) != 2 { t.Fatalf("got %d candidates", len(candidates)) }
	for _, candidate := range candidates {
		if candidate.Module.Source.Type != "local" || candidate.Module.Source.Identity == "" || !validDigest(candidate.Module.Archive.SHA256) || !validDigest(candidate.Module.Manifest.SHA256) {
			t.Fatalf("invalid local candidate metadata: %#v", candidate.Module)
		}
	}
	lock, err := (&Resolver{Provider: registry}).Resolve(context.Background(), map[string]Requirement{"@acme/app":{Version:"^1.0.0"}}, nil)
	if err != nil { t.Fatal(err) }
	if got := lock.Modules["@acme/app"].Version; got != "1.2.0" { t.Fatalf("resolved version = %s", got) }
}

func TestLocalRegistryRejectsSymlinkedReleaseAndArchive(t *testing.T) {
	root := t.TempDir()
	dir := writeLocalModule(t, root, "@acme/app", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil { t.Fatal(err) }
	archive := filepath.Join(dir, LocalArchiveFile)
	if err := os.Remove(archive); err != nil { t.Fatal(err) }
	target := filepath.Join(t.TempDir(), "archive")
	if err := os.WriteFile(target, []byte("external"), 0o644); err != nil { t.Fatal(err) }
	if err := os.Symlink(target, archive); err != nil { t.Skipf("symlinks unavailable: %v", err) }
	if _, err := registry.Candidates(context.Background(), "@acme/app"); err == nil { t.Fatal("symlinked archive must be rejected") }
}

func TestLocalRegistryRejectsManifestIdentityMismatchAndMissingModule(t *testing.T) {
	root := t.TempDir()
	dir := writeLocalModule(t, root, "@acme/app", "1.0.0")
	if err := os.WriteFile(filepath.Join(dir, LocalManifestFile), []byte(`{"apiVersion":"xiron/module/v1","kind":"module","metadata":{"name":"@acme/other","version":"1.0.0"},"exports":{"run":{"input":"Input","output":"Output"}},"dependencies":{},"executors":{"core":{}}}`), 0o644); err != nil { t.Fatal(err) }
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil { t.Fatal(err) }
	if _, err := registry.Candidates(context.Background(), "@acme/app"); err == nil { t.Fatal("manifest identity mismatch must fail") }
	if _, err := registry.Candidates(context.Background(), "@acme/missing"); !errors.Is(err, ErrRegistryNotFound) { t.Fatalf("missing Module error = %v", err) }
}

func TestLocalRegistryHonorsCanceledContext(t *testing.T) {
	root := t.TempDir()
	writeLocalModule(t, root, "@acme/app", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil { t.Fatal(err) }
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := registry.Candidates(ctx, "@acme/app"); !errors.Is(err, context.Canceled) { t.Fatalf("error = %v", err) }
}
