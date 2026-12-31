package executor_test

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/xiron-runtime/xiron/application/executor"
	execstore "github.com/xiron-runtime/xiron/application/executor/store"
	"github.com/xiron-runtime/xiron/application/internal/artifact"
)

func TestInstallerDoesNotReuseTamperedContentAddressedHit(t *testing.T) {
	root, manifest := writeInstallerReleaseSource(t, "example:integrity", "1.0.0")
	store, err := execstore.NewFileassemblyStore(filepath.Join(t.TempDir(), "store"))
	if err != nil {
		t.Fatal(err)
	}
	installer := &executor.Installer{Store: store, Downloader: executor.NewHTTPDownloader()}
	pkg := &executor.Package{
		Type: "example:integrity", Version: "1.0.0", Registry: "local",
		Artifact: executor.Artifact{
			URL:    (&url.URL{Scheme: "file", Path: filepath.ToSlash(filepath.Join(root, "runtime-bin"))}).String(),
			Name:   "runtime-bin",
			SHA256: manifest.Platforms[executor.HostPlatform()].SHA256,
		},
		Manifest: installerManifestBytes(t, manifest),
	}
	if _, err := installer.Install(context.Background(), pkg); err != nil {
		t.Fatalf("initial install: %v", err)
	}
	installed, err := store.Get(context.Background(), pkg.Type, pkg.Version)
	if err != nil {
		t.Fatalf("get installed package: %v", err)
	}
	if err := executor.VerifyInstalled(context.Background(), store, installed); err != nil {
		t.Fatalf("verify intact installed package: %v", err)
	}
	if err := os.WriteFile(filepath.Join(installed.RootDir, "runtime-bin"), []byte("tampered payload"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := executor.VerifyInstalled(context.Background(), store, installed); !errors.Is(err, executor.ErrIntegrityConflict) {
		t.Fatalf("verify tampered cache entry: want ErrIntegrityConflict, got %v", err)
	}
	if _, err := installer.Install(context.Background(), pkg); !errors.Is(err, executor.ErrIntegrityConflict) {
		t.Fatalf("reinstall of tampered cache entry: want ErrIntegrityConflict, got %v", err)
	}
}

type countingDownloader struct {
	inner executor.Downloader
	calls int
}

func (d *countingDownloader) Download(ctx context.Context, rawURL, dst string) error {
	d.calls++
	return d.inner.Download(ctx, rawURL, dst)
}

func TestInstallerReusesVerifiedArchiveCASWithoutDownloadingAgain(t *testing.T) {
	root, manifest := writeInstallerReleaseSource(t, "example:archive-cache", "1.0.0")
	store, err := execstore.NewFileassemblyStore(filepath.Join(t.TempDir(), "store"))
	if err != nil {
		t.Fatal(err)
	}
	downloader := &countingDownloader{inner: executor.NewHTTPDownloader()}
	installer := &executor.Installer{Store: store, Downloader: downloader}
	pkg := &executor.Package{
		Type: "example:archive-cache", Version: "1.0.0", Registry: "local",
		Artifact: executor.Artifact{
			URL:    (&url.URL{Scheme: "file", Path: filepath.ToSlash(filepath.Join(root, "runtime-bin"))}).String(),
			Name:   "runtime-bin",
			SHA256: manifest.Platforms[executor.HostPlatform()].SHA256,
		},
		Manifest: installerManifestBytes(t, manifest),
	}
	if _, err := installer.Install(context.Background(), pkg); err != nil {
		t.Fatalf("initial install: %v", err)
	}
	if downloader.calls != 1 {
		t.Fatalf("download calls after initial install = %d, want 1", downloader.calls)
	}
	// A second Executor version with identical package bytes must reuse the
	// same CAS object without another download while retaining the historical
	// .artifact entry in its installed tree.
	manifest.Metadata.Version = "1.0.1"
	pkg2 := *pkg
	pkg2.Version = "1.0.1"
	pkg2.Manifest = installerManifestBytes(t, manifest)
	result, err := installer.Install(context.Background(), &pkg2)
	if err != nil {
		t.Fatalf("install second version from CAS: %v", err)
	}
	if result.AlreadyPresent {
		t.Fatal("second version unexpectedly resolved to an existing install")
	}
	if downloader.calls != 1 {
		t.Fatalf("download calls after second version = %d, want one shared archive download", downloader.calls)
	}
	cas, err := artifact.NewFileCAS(filepath.Join(store.Root(), ".objects", "archives"))
	if err != nil {
		t.Fatal(err)
	}
	object, found, err := cas.Lookup(context.Background(), pkg.Artifact.SHA256)
	if err != nil || !found {
		t.Fatalf("archive CAS lookup = found %v, err %v; want verified object", found, err)
	}
	stagedArtifact := filepath.Join(result.Installed.RootDir, ".artifact")
	artifactInfo, err := os.Stat(stagedArtifact)
	if err != nil {
		t.Fatalf("second installed version lost .artifact payload: %v", err)
	}
	objectInfo, err := os.Stat(object)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(artifactInfo, objectInfo) {
		t.Fatal("installed .artifact is not a hard link to the immutable CAS object")
	}
}
