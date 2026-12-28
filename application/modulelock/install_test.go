package modulelock

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xiron-runtime/xiron/application/internal/artifact"
)

func makeInstallFixture(t *testing.T, root, id, version string) (Lock, string) {
	t.Helper()
	artifactBytes := []byte("executor bytes")
	artifactHash := sha256.Sum256(artifactBytes)
	payload := []byte(fmt.Sprintf(`{"apiVersion":"xiron/module/v1","kind":"module","metadata":{"name":"@acme/app","version":"1.0.0"},"exports":{"run":{"input":"Input","output":"Output"}},"dependencies":{},"executors":{"core":{"artifacts":{"linux-amd64":{"path":"bin/core","sha256":"sha256:%s"}},"runtime":{"kind":"process","protocol":"xiron/executor/v1","transport":"stdio-json","entrypoint":"core"}}}}`, hex.EncodeToString(artifactHash[:])))
	manifestHash := sha256.Sum256(payload)
	var archive bytes.Buffer
	gz := gzip.NewWriter(&archive)
	tw := tar.NewWriter(gz)
	for name, body := range map[string][]byte{LocalManifestFile: payload, "bin/core": artifactBytes} {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(body)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(body); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	archivePath := filepath.Join(root, "package.tar.gz")
	if err := os.WriteFile(archivePath, archive.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	archiveHash := sha256.Sum256(archive.Bytes())
	lock := New()
	lock.Modules[id] = Module{
		Requested:    "1.0.0",
		Version:      version,
		Source:       Source{Type: "local", Identity: "local:test/@acme/app@1.0.0"},
		Archive:      Digest{SHA256: "sha256:" + hex.EncodeToString(archiveHash[:])},
		Manifest:     Digest{SHA256: "sha256:" + hex.EncodeToString(manifestHash[:])},
		Dependencies: map[string]string{},
		Executors: map[string]Executor{
			"core": {
				Protocol:  "xiron/executor/v1",
				Runtime:   "process",
				Artifacts: map[string]string{"linux-amd64": "sha256:" + hex.EncodeToString(artifactHash[:])},
			},
		},
	}
	return lock, archivePath
}

func TestInstallLockedVerifiesCachesAndPublishesExactPackage(t *testing.T) {
	root := t.TempDir()
	lock, archive := makeInstallFixture(t, root, "@acme/app", "1.0.0")
	options := InstallOptions{ArchivePath: archive, CASRoot: filepath.Join(root, "cas"), InstallRoot: filepath.Join(root, "modules")}
	path, reused, err := InstallLocked(context.Background(), lock, "@acme/app", options)
	if err != nil {
		t.Fatal(err)
	}
	if reused {
		t.Fatal("first install unexpectedly reused CAS object")
	}
	for _, name := range []string{LocalManifestFile, "bin/core"} {
		if _, err := os.Stat(filepath.Join(path, name)); err != nil {
			t.Fatalf("missing installed file %s: %v", name, err)
		}
	}
	path, reused, err = InstallLocked(context.Background(), lock, "@acme/app", options)
	if err != nil {
		t.Fatal(err)
	}
	if !reused {
		t.Fatal("second install should reuse verified CAS object")
	}
	if path != filepath.Join(options.InstallRoot, "@acme", "app", "1.0.0") {
		t.Fatalf("unexpected install path %s", path)
	}
}

func TestInstallLockedRejectsArchiveAndManifestDigestMismatch(t *testing.T) {
	root := t.TempDir()
	lock, archive := makeInstallFixture(t, root, "@acme/app", "1.0.0")
	options := InstallOptions{ArchivePath: archive, CASRoot: filepath.Join(root, "cas"), InstallRoot: filepath.Join(root, "modules")}
	module := lock.Modules["@acme/app"]
	module.Archive.SHA256 = "sha256:" + string(bytes.Repeat([]byte("0"), 64))
	lock.Modules["@acme/app"] = module
	if _, _, err := InstallLocked(context.Background(), lock, "@acme/app", options); err == nil {
		t.Fatal("archive digest mismatch accepted")
	}
	lock, archive = makeInstallFixture(t, root, "@acme/app", "1.0.0")
	options.ArchivePath = archive
	module = lock.Modules["@acme/app"]
	module.Manifest.SHA256 = "sha256:" + string(bytes.Repeat([]byte("0"), 64))
	lock.Modules["@acme/app"] = module
	if _, _, err := InstallLocked(context.Background(), lock, "@acme/app", options); !errors.Is(err, artifact.ErrChecksumMismatch) {
		t.Fatalf("manifest mismatch error = %v", err)
	}
}

func TestInstallLockedRejectsUnsafeInstallRootAndDoesNotPublishOnFailure(t *testing.T) {
	root := t.TempDir()
	lock, archive := makeInstallFixture(t, root, "@acme/app", "1.0.0")
	real := filepath.Join(root, "real")
	if err := os.Mkdir(real, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "linked")
	if err := os.Symlink(real, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	options := InstallOptions{ArchivePath: archive, CASRoot: filepath.Join(root, "cas"), InstallRoot: link}
	if _, _, err := InstallLocked(context.Background(), lock, "@acme/app", options); err == nil {
		t.Fatal("symlink install root accepted")
	}
	options.InstallRoot = filepath.Join(root, "safe")
	module := lock.Modules["@acme/app"]
	module.Manifest.SHA256 = "sha256:" + string(bytes.Repeat([]byte("0"), 64))
	lock.Modules["@acme/app"] = module
	if _, _, err := InstallLocked(context.Background(), lock, "@acme/app", options); err == nil {
		t.Fatal("invalid manifest unexpectedly installed")
	}
	if _, err := os.Stat(filepath.Join(options.InstallRoot, "@acme", "app", "1.0.0")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed install published destination: %v", err)
	}
}

func TestInstallLockedDetectsCorruptExistingExecutorArtifact(t *testing.T) {
	root := t.TempDir()
	lock, archive := makeInstallFixture(t, root, "@acme/app", "1.0.0")
	options := InstallOptions{
		ArchivePath: archive,
		CASRoot:     filepath.Join(root, "cas"),
		InstallRoot: filepath.Join(root, "modules"),
	}
	installed, _, err := InstallLocked(context.Background(), lock, "@acme/app", options)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(installed, "bin", "core"), []byte("tampered"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := InstallLocked(context.Background(), lock, "@acme/app", options); !errors.Is(err, artifact.ErrChecksumMismatch) {
		t.Fatalf("corrupt existing artifact error = %v", err)
	}
}

func TestInstallLockedRejectsSymlinkedArtifactParentOnReuse(t *testing.T) {
	root := t.TempDir()
	lock, archive := makeInstallFixture(t, root, "@acme/app", "1.0.0")
	options := InstallOptions{
		ArchivePath: archive,
		CASRoot:     filepath.Join(root, "cas"),
		InstallRoot: filepath.Join(root, "modules"),
	}
	installed, _, err := InstallLocked(context.Background(), lock, "@acme/app", options)
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(root, "outside")
	if err := os.Mkdir(outside, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "core"), []byte("executor bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(installed, "bin", "core")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(installed, "bin")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(installed, "bin")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, _, err := InstallLocked(context.Background(), lock, "@acme/app", options); !errors.Is(err, ErrInvalidLock) {
		t.Fatalf("symlinked artifact parent error = %v, want ErrInvalidLock", err)
	}
}

func TestPublishInstallStageRequiresContainedStageAndVersion(t *testing.T) {
	root := t.TempDir()
	modulePath := filepath.Join(root, "module")
	if err := os.Mkdir(modulePath, 0o755); err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(modulePath, ".install-stage-test")
	if err := os.Mkdir(stage, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := publishInstallStage(modulePath, stage, "1.0.0"); err != nil {
		t.Fatalf("publish valid stage: %v", err)
	}
	if info, err := os.Stat(filepath.Join(modulePath, "1.0.0")); err != nil || !info.IsDir() {
		t.Fatalf("published version directory missing: info=%v err=%v", info, err)
	}

	outside := filepath.Join(root, ".install-stage-outside")
	if err := os.Mkdir(outside, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := publishInstallStage(modulePath, outside, "2.0.0"); !errors.Is(err, ErrInvalidLock) {
		t.Fatalf("outside stage error = %v, want ErrInvalidLock", err)
	}
	if err := publishInstallStage(modulePath, filepath.Join(modulePath, ".install-stage-invalid"), "../escape"); !errors.Is(err, ErrInvalidLock) {
		t.Fatalf("invalid version error = %v, want ErrInvalidLock", err)
	}
	if _, err := os.Stat(filepath.Join(root, "escape")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid publication created escaped destination: %v", err)
	}
}

func TestDigestArtifactAtRootRejectsSymlinkAndTraversal(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	payload := []byte("verified executor")
	if err := os.WriteFile(filepath.Join(root, "bin", "core"), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	want := artifact.DigestBytes(payload)
	got, err := digestArtifactAtRoot(context.Background(), root, "bin/core")
	if err != nil || got != want {
		t.Fatalf("digestArtifactAtRoot = %q, %v; want %q", got, err, want)
	}
	for _, invalid := range []string{"../outside", "bin/../outside", "./bin/core"} {
		if _, err := digestArtifactAtRoot(context.Background(), root, invalid); !errors.Is(err, ErrInvalidLock) {
			t.Errorf("path %q error = %v, want ErrInvalidLock", invalid, err)
		}
	}
	outside := filepath.Join(t.TempDir(), "core")
	if err := os.WriteFile(outside, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "bin", "core")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "bin")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Dir(outside), filepath.Join(root, "bin")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := digestArtifactAtRoot(context.Background(), root, "bin/core"); !errors.Is(err, ErrInvalidLock) {
		t.Fatalf("symlink error = %v, want ErrInvalidLock", err)
	}
}

func TestReadBoundedRegularFileAtRootRejectsSymlinksAndTraversal(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "meta"), 0o755); err != nil {
		t.Fatal(err)
	}
	payload := []byte("bounded manifest")
	if err := os.WriteFile(filepath.Join(root, "meta", "manifest.json"), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := readBoundedRegularFileAtRoot(root, "meta/manifest.json", int64(len(payload)))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("read bounded file = %q, %v", got, err)
	}
	if _, err := readBoundedRegularFileAtRoot(root, "meta/manifest.json", int64(len(payload)-1)); err == nil {
		t.Fatal("oversized file accepted")
	}
	for _, invalid := range []string{"../manifest.json", "meta/../manifest.json", "./meta/manifest.json"} {
		if _, err := readBoundedRegularFileAtRoot(root, invalid, 1024); !errors.Is(err, ErrInvalidLock) {
			t.Errorf("path %q error = %v, want ErrInvalidLock", invalid, err)
		}
	}
	outside := filepath.Join(t.TempDir(), "manifest.json")
	if err := os.WriteFile(outside, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "meta", "manifest.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "meta")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Dir(outside), filepath.Join(root, "meta")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := readBoundedRegularFileAtRoot(root, "meta/manifest.json", 1024); !errors.Is(err, ErrInvalidLock) {
		t.Fatalf("symlinked parent error = %v, want ErrInvalidLock", err)
	}
	if err := os.Remove(filepath.Join(root, "meta")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "meta"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "meta", "manifest.json")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := readBoundedRegularFileAtRoot(root, "meta/manifest.json", 1024); !errors.Is(err, ErrInvalidLock) {
		t.Fatalf("symlinked file error = %v, want ErrInvalidLock", err)
	}
}

func TestInstallDirectoryHelpersRejectSymlinkedComponents(t *testing.T) {
	root := t.TempDir()
	real := filepath.Join(root, "real")
	if err := os.Mkdir(real, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "linked")
	if err := os.Symlink(real, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := ensureRealDirectory(filepath.Join(link, "nested")); !errors.Is(err, ErrInvalidLock) {
		t.Fatalf("symlinked ancestor error = %v, want ErrInvalidLock", err)
	}
	parent := filepath.Join(root, "parent")
	if err := os.Mkdir(parent, 0o755); err != nil {
		t.Fatal(err)
	}
	child := filepath.Join(parent, "child")
	if err := os.Symlink(real, child); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := ensureDirectoryChain(parent, child); !errors.Is(err, ErrInvalidLock) {
		t.Fatalf("symlinked child error = %v, want ErrInvalidLock", err)
	}
}

func TestEnsureRealDirectoryCreatesNestedPathThroughRootHandles(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "scope", "module", "1.0.0")
	if err := ensureRealDirectory(target); err != nil {
		t.Fatalf("ensure nested directory: %v", err)
	}
	info, err := os.Stat(target)
	if err != nil || !info.IsDir() {
		t.Fatalf("created directory info=%v err=%v", info, err)
	}
}

func TestInstallRootHelpersUseOpenedModuleDirectoryForPublication(t *testing.T) {
	parent := t.TempDir()
	modulePath := filepath.Join(parent, "module")
	if err := os.Mkdir(modulePath, 0o755); err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(modulePath, ".install-stage-test")
	if err := os.Mkdir(stage, 0o755); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(modulePath)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	moved := filepath.Join(parent, "original")
	if err := os.Rename(modulePath, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(modulePath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := publishInstallStageAtRoot(root, modulePath, stage, "1.0.0"); err != nil {
		t.Fatalf("publish through original directory handle: %v", err)
	}
	if info, err := os.Stat(filepath.Join(moved, "1.0.0")); err != nil || !info.IsDir() {
		t.Fatalf("published directory info=%v err=%v", info, err)
	}
	if _, err := os.Stat(filepath.Join(modulePath, "1.0.0")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("replacement path unexpectedly received publication: %v", err)
	}
}

func TestCreateAndPublishInstallStageThroughRetainedRoot(t *testing.T) {
	parent := t.TempDir()
	modulePath := filepath.Join(parent, "module")
	if err := os.Mkdir(modulePath, 0o755); err != nil {
		t.Fatal(err)
	}
	moduleRoot, err := os.OpenRoot(modulePath)
	if err != nil {
		t.Fatal(err)
	}
	defer moduleRoot.Close()
	stageName, err := createInstallStage(moduleRoot)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(stageName, ".install-stage-") || filepath.Base(stageName) != stageName {
		t.Fatalf("unsafe stage name %q", stageName)
	}
	stageRoot, err := moduleRoot.OpenRoot(stageName)
	if err != nil {
		t.Fatal(err)
	}
	if err := stageRoot.WriteFile("payload", []byte("verified"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := stageRoot.Close(); err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(parent, "original-module")
	if err := os.Rename(modulePath, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(modulePath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := publishInstallStageNameAtRoot(moduleRoot, stageName, "1.0.0"); err != nil {
		t.Fatalf("publish through retained Module root: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(moved, "1.0.0", "payload")); err != nil || string(got) != "verified" {
		t.Fatalf("published payload = %q, err=%v", got, err)
	}
	if _, err := os.Stat(filepath.Join(modulePath, "1.0.0")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("replacement Module path received publication: %v", err)
	}
}
