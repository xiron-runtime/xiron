package executor_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/xiron-runtime/xiron/application/executor"
	execstore "github.com/xiron-runtime/xiron/application/executor/store"
	"github.com/xiron-runtime/xiron/application/internal/artifact"
	executorrt "github.com/xiron-runtime/xiron/shared/types/executor"
)

func writeInstallerReleaseSource(t *testing.T, typ, version string) (string, *executorrt.Manifest) {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "runtime-bin"), []byte("#!/bin/sh\necho pack\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	payload, err := os.ReadFile(filepath.Join(root, "runtime-bin"))
	if err != nil {
		t.Fatal(err)
	}
	payloadDigest := sha256.Sum256(payload)
	payloadSHA256 := "sha256:" + hex.EncodeToString(payloadDigest[:])

	manifest := &executorrt.Manifest{
		APIVersion: executorrt.APIVersion,
		Kind:       executorrt.Kind,
		Metadata: executorrt.ManifestMetadata{
			Name: typ, Version: version, Description: "pack test",
		},
		Runtime: executorrt.ManifestRuntime{
			Type:       executorrt.RuntimeKindProcess,
			Entrypoint: "runtime-bin",
			Protocol:   executorrt.ProtocolJSONV1,
		},
		Capabilities: []string{"echo"},
		Platforms: map[string]executorrt.Platform{
			executorrt.HostPlatform(): {
				Artifact: "runtime-bin",
				SHA256:   payloadSHA256,
			},
		},
	}
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, executorrt.ManifestFile), data, 0o644); err != nil {
		t.Fatal(err)
	}
	return root, manifest
}

func installerManifestBytes(t *testing.T, manifest *executorrt.Manifest) []byte {
	t.Helper()
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestInstallerReplaceActivatesOnlyValidatedCandidate(t *testing.T) {
	root, manifest := writeInstallerReleaseSource(t, "example:echo", "1.0.0")
	store, err := execstore.NewFileassemblyStore(filepath.Join(t.TempDir(), "store"))
	if err != nil {
		t.Fatal(err)
	}
	installer := &executor.Installer{
		Store:      store,
		Downloader: executor.NewHTTPDownloader(),
	}
	pkg := &executor.Package{
		Type:     "example:echo",
		Version:  "1.0.0",
		Registry: "local",
		Artifact: executor.Artifact{
			URL:    "file://" + filepath.Join(root, "runtime-bin"),
			Name:   "runtime-bin",
			SHA256: manifest.Platforms[executor.HostPlatform()].SHA256,
		},
		Manifest: installerManifestBytes(t, manifest),
	}
	if _, err := installer.Install(context.Background(), pkg); err != nil {
		t.Fatalf("initial install: %v", err)
	}
	original, err := store.Get(context.Background(), pkg.Type, pkg.Version)
	if err != nil {
		t.Fatalf("get initial install: %v", err)
	}
	originalPayload, err := os.ReadFile(filepath.Join(original.RootDir, "runtime-bin"))
	if err != nil {
		t.Fatalf("read initial payload: %v", err)
	}

	// A malformed replacement must fail before activation and leave the
	// previous committed generation retrievable and byte-for-byte intact.
	invalid := *pkg
	invalid.Manifest = []byte("{invalid json")
	if _, err := installer.Replace(context.Background(), &invalid); err == nil {
		t.Fatal("replacement with malformed manifest unexpectedly succeeded")
	}
	stillActive, err := store.Get(context.Background(), pkg.Type, pkg.Version)
	if err != nil {
		t.Fatalf("previous install disappeared after failed replacement: %v", err)
	}
	if stillActive.Digest != original.Digest {
		t.Fatalf("failed replacement changed active digest from %s to %s", original.Digest, stillActive.Digest)
	}
	stillPresent, err := os.ReadFile(filepath.Join(stillActive.RootDir, "runtime-bin"))
	if err != nil {
		t.Fatalf("read previous payload after failed replacement: %v", err)
	}
	if !bytes.Equal(stillPresent, originalPayload) {
		t.Fatal("failed replacement changed the previous installed payload")
	}

	// A valid candidate with changed bytes is committed and activated while
	// the old immutable directory remains available to existing readers.
	newPayload := []byte("#!/bin/sh\necho replacement\n")
	if err := os.WriteFile(filepath.Join(root, "runtime-bin"), newPayload, 0o755); err != nil {
		t.Fatal(err)
	}
	newManifest := *manifest
	newManifest.Platforms = map[string]executorrt.Platform{
		executor.HostPlatform(): {
			Artifact: "runtime-bin",
			SHA256:   artifact.DigestBytes(newPayload),
		},
	}
	replacement := *pkg
	replacement.Artifact.SHA256 = artifact.DigestBytes(newPayload)
	replacement.Manifest = installerManifestBytes(t, &newManifest)
	if _, err := installer.Replace(context.Background(), &replacement); err != nil {
		t.Fatalf("valid replacement: %v", err)
	}
	active, err := store.Get(context.Background(), pkg.Type, pkg.Version)
	if err != nil {
		t.Fatalf("get active replacement: %v", err)
	}
	if active.Digest == original.Digest {
		t.Fatal("valid replacement did not switch the active digest")
	}
	if _, err := os.Stat(filepath.Join(original.RootDir, "runtime-bin")); err != nil {
		t.Fatalf("previous immutable generation was reclaimed while readers may still use it: %v", err)
	}
	listed, err := store.List(context.Background(), pkg.Type)
	if err != nil {
		t.Fatalf("list active runtimes: %v", err)
	}
	if len(listed) != 1 || listed[0].Digest != active.Digest {
		t.Fatalf("List returned %+v, want only active digest %s", listed, active.Digest)
	}
}

func TestInstallerConcurrentReplacementReadersNeverSeeMissingActive(t *testing.T) {
	rootA, manifestA := writeInstallerReleaseSource(t, "example:echo", "1.0.0")
	rootB, manifestB := writeInstallerReleaseSource(t, "example:echo", "1.0.0")
	makePackage := func(root string, manifest *executorrt.Manifest) *executor.Package {
		return &executor.Package{
			Type:     "example:echo",
			Version:  "1.0.0",
			Registry: "local",
			Artifact: executor.Artifact{
				URL:    "file://" + filepath.Join(root, "runtime-bin"),
				Name:   "runtime-bin",
				SHA256: manifest.Platforms[executor.HostPlatform()].SHA256,
			},
			Manifest: installerManifestBytes(t, manifest),
		}
	}
	pkgA := makePackage(rootA, manifestA)
	pkgB := makePackage(rootB, manifestB)
	if err := os.WriteFile(filepath.Join(rootB, "runtime-bin"), []byte("#!/bin/sh\necho concurrent replacement\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	payloadB, err := os.ReadFile(filepath.Join(rootB, "runtime-bin"))
	if err != nil {
		t.Fatal(err)
	}
	manifestB.Platforms = map[string]executorrt.Platform{
		executor.HostPlatform(): {
			Artifact: "runtime-bin",
			SHA256:   artifact.DigestBytes(payloadB),
		},
	}
	pkgB = makePackage(rootB, manifestB)

	storeRoot := filepath.Join(t.TempDir(), "store")
	storeA, err := execstore.NewFileassemblyStore(storeRoot)
	if err != nil {
		t.Fatal(err)
	}
	storeB, err := execstore.NewFileassemblyStore(storeRoot)
	if err != nil {
		t.Fatal(err)
	}
	installerA := &executor.Installer{Store: storeA, Downloader: executor.NewHTTPDownloader()}
	installerB := &executor.Installer{Store: storeB, Downloader: executor.NewHTTPDownloader()}
	if _, err := installerA.Install(context.Background(), pkgA); err != nil {
		t.Fatalf("initial install: %v", err)
	}

	start := make(chan struct{})
	stopReader := make(chan struct{})
	readerDone := make(chan struct{})
	readerErr := make(chan error, 1)
	go func() {
		defer close(readerDone)
		<-start
		for {
			select {
			case <-stopReader:
				return
			default:
			}
			installed, err := storeA.Get(context.Background(), pkgA.Type, pkgA.Version)
			if err != nil {
				select {
				case readerErr <- err:
				default:
				}
				return
			}
			if installed == nil || installed.Digest == "" {
				select {
				case readerErr <- errors.New("reader observed an empty active install"):
				default:
				}
				return
			}
			runtime.Gosched()
		}
	}()

	var writers sync.WaitGroup
	writerErr := make(chan error, 2)
	for _, item := range []struct {
		installer *executor.Installer
		pkg       *executor.Package
	}{
		{installerA, pkgA},
		{installerB, pkgB},
	} {
		writers.Add(1)
		go func(installer *executor.Installer, pkg *executor.Package) {
			defer writers.Done()
			<-start
			for attempt := 0; attempt < 10; attempt++ {
				if _, err := installer.Replace(context.Background(), pkg); err != nil {
					select {
					case writerErr <- err:
					default:
					}
					return
				}
				runtime.Gosched()
			}
		}(item.installer, item.pkg)
	}

	close(start)
	writers.Wait()
	close(stopReader)
	<-readerDone
	select {
	case err := <-readerErr:
		t.Fatalf("concurrent reader observed an unavailable runtime: %v", err)
	default:
	}
	select {
	case err := <-writerErr:
		t.Fatalf("concurrent replacement failed: %v", err)
	default:
	}

	active, err := storeA.Get(context.Background(), pkgA.Type, pkgA.Version)
	if err != nil {
		t.Fatalf("get final active runtime: %v", err)
	}
	if active.Digest != pkgA.Digest && active.Digest != pkgB.Digest {
		t.Fatalf("unexpected active digest %q", active.Digest)
	}
	listed, err := storeA.List(context.Background(), pkgA.Type)
	if err != nil {
		t.Fatalf("list active runtime: %v", err)
	}
	if len(listed) != 1 || listed[0].Digest != active.Digest {
		t.Fatalf("List returned %+v, want one active generation %s", listed, active.Digest)
	}
}

func TestInstallerFailsOnArchiveChecksumMismatch(t *testing.T) {
	// Pack a known archive, then install it with a wrong SHA-256 so the
	// materialization checksum verification rejects it.
	root, manifest := writeInstallerReleaseSource(t, "example:echo", "1.0.0")

	result, err := executor.Pack(executor.PackOptions{
		SourceDir: root,
		OutputDir: filepath.Join(t.TempDir(), "dist"),
	})
	if err != nil {
		t.Fatalf("Pack: %v", err)
	}

	// Use a wrong SHA-256 to trigger checksum mismatch.
	wrongDigest := sha256.Sum256([]byte("wrong"))
	wrongSHA256 := "sha256:" + hex.EncodeToString(wrongDigest[:])

	store, err := execstore.NewFileassemblyStore(filepath.Join(t.TempDir(), "store"))
	if err != nil {
		t.Fatal(err)
	}

	installer := &executor.Installer{
		Store:      store,
		Downloader: executor.NewHTTPDownloader(),
	}
	pkg := &executor.Package{
		Type:     result.Type,
		Version:  result.Version,
		Registry: "local",
		Artifact: executor.Artifact{
			URL:    "file://" + result.ArchivePath,
			Name:   filepath.Base(result.ArchivePath),
			SHA256: wrongSHA256,
		},
		Manifest: installerManifestBytes(t, manifest),
	}
	_, err = installer.Install(context.Background(), pkg)
	if err == nil {
		t.Fatal("installation should have failed on archive checksum mismatch")
	}
	if !errors.Is(err, artifact.ErrChecksumMismatch) {
		t.Fatalf("expected checksum mismatch error, got: %v", err)
	}
}

func TestInstallerRejectsCorruptArchiveAfterChecksumVerification(t *testing.T) {
	root, manifest := writeInstallerReleaseSource(t, "example:echo", "1.0.0")
	archivePath := filepath.Join(root, executorrt.PackageArchiveName("example:echo", "1.0.0"))
	corruptArchive := []byte{0x1f, 0x8b, 0x00, 0x00, 0xff}
	if err := os.WriteFile(archivePath, corruptArchive, 0o644); err != nil {
		t.Fatal(err)
	}
	archiveDigest := sha256.Sum256(corruptArchive)
	archiveSHA256 := "sha256:" + hex.EncodeToString(archiveDigest[:])

	store, err := execstore.NewFileassemblyStore(filepath.Join(t.TempDir(), "store"))
	if err != nil {
		t.Fatal(err)
	}
	installer := &executor.Installer{
		Store:      store,
		Downloader: executor.NewHTTPDownloader(),
	}
	pkg := &executor.Package{
		Type:     "example:echo",
		Version:  "1.0.0",
		Registry: "local",
		Artifact: executor.Artifact{
			URL:    "file://" + archivePath,
			Name:   filepath.Base(archivePath),
			SHA256: archiveSHA256,
		},
		Manifest: installerManifestBytes(t, manifest),
	}

	_, err = installer.Install(context.Background(), pkg)
	if err == nil {
		t.Fatal("installation should reject the corrupt gzip archive")
	}
	if errors.Is(err, artifact.ErrChecksumMismatch) {
		t.Fatalf("archive checksum matched the supplied bytes, so failure must come from archive validation, got %v", err)
	}
}

func TestInstallerFailsOnRawPayloadChecksumMismatch(t *testing.T) {
	root, manifest := writeInstallerReleaseSource(t, "example:echo", "1.0.0")

	store, err := execstore.NewFileassemblyStore(filepath.Join(t.TempDir(), "store"))
	if err != nil {
		t.Fatal(err)
	}

	// Use a wrong SHA-256 to trigger checksum mismatch on the raw binary.
	wrongDigest := sha256.Sum256([]byte("wrong"))
	wrongSHA256 := "sha256:" + hex.EncodeToString(wrongDigest[:])

	installer := &executor.Installer{
		Store:      store,
		Downloader: executor.NewHTTPDownloader(),
	}
	pkg := &executor.Package{
		Type:     "example:echo",
		Version:  "1.0.0",
		Registry: "local",
		Artifact: executor.Artifact{
			URL:    "file://" + filepath.Join(root, "runtime-bin"),
			Name:   "runtime-bin",
			SHA256: wrongSHA256,
		},
		Manifest: installerManifestBytes(t, manifest),
	}
	_, err = installer.Install(context.Background(), pkg)
	if err == nil {
		t.Fatal("installation should have failed on raw payload checksum mismatch")
	}
	if !errors.Is(err, artifact.ErrChecksumMismatch) {
		t.Fatalf("expected checksum mismatch error, got: %v", err)
	}
}

func TestInstallerReplaceValidationFailurePreservesPreviousGeneration(t *testing.T) {
	root, manifest := writeInstallerReleaseSource(t, "example:echo", "1.0.0")
	packed, err := executor.Pack(executor.PackOptions{
		SourceDir: root,
		OutputDir: filepath.Join(t.TempDir(), "dist"),
	})
	if err != nil {
		t.Fatalf("Pack: %v", err)
	}
	archiveBytes, err := os.ReadFile(packed.ArchivePath)
	if err != nil {
		t.Fatal(err)
	}
	archiveDigest := sha256.Sum256(archiveBytes)
	archiveSHA256 := "sha256:" + hex.EncodeToString(archiveDigest[:])

	store, err := execstore.NewFileassemblyStore(filepath.Join(t.TempDir(), "store"))
	if err != nil {
		t.Fatal(err)
	}
	installer := &executor.Installer{
		Store:      store,
		Downloader: executor.NewHTTPDownloader(),
	}
	pkg := &executor.Package{
		Type:     packed.Type,
		Version:  packed.Version,
		Registry: "local",
		Artifact: executor.Artifact{
			URL:    "file://" + packed.ArchivePath,
			Name:   filepath.Base(packed.ArchivePath),
			SHA256: archiveSHA256,
		},
		Manifest: installerManifestBytes(t, manifest),
	}
	first, err := installer.Install(context.Background(), pkg)
	if err != nil {
		t.Fatalf("initial Install: %v", err)
	}

	invalidManifest := *manifest
	invalidManifest.Metadata.Name = "example:other"
	invalid := *pkg
	invalid.Manifest = installerManifestBytes(t, &invalidManifest)
	if _, err := installer.Replace(context.Background(), &invalid); err == nil {
		t.Fatal("Replace accepted a package whose manifest identity does not match the resolved package")
	}

	active, err := store.Get(context.Background(), pkg.Type, pkg.Version)
	if err != nil {
		t.Fatalf("Get after rejected Replace: %v", err)
	}
	if active.Digest != first.Installed.Digest {
		t.Fatalf("rejected Replace changed active digest from %q to %q", first.Installed.Digest, active.Digest)
	}
	if _, err := os.Stat(filepath.Join(active.RootDir, "runtime-bin")); err != nil {
		t.Fatalf("last-known-good payload is missing after rejected Replace: %v", err)
	}
}

func TestInstallerEnforcesConfiguredArchiveLimitsAndPreservesActiveGeneration(t *testing.T) {
	root, manifest := writeInstallerReleaseSource(t, "example:echo", "1.0.0")
	packed, err := executor.Pack(executor.PackOptions{SourceDir: root, OutputDir: filepath.Join(t.TempDir(), "dist")})
	if err != nil {
		t.Fatalf("Pack: %v", err)
	}
	store, err := execstore.NewFileassemblyStore(filepath.Join(t.TempDir(), "store"))
	if err != nil {
		t.Fatal(err)
	}
	installer := &executor.Installer{Store: store, Downloader: executor.NewHTTPDownloader()}
	pkg := &executor.Package{
		Type: packed.Type, Version: packed.Version, Registry: "local",
		Artifact: executor.Artifact{URL: "file://" + packed.ArchivePath, Name: filepath.Base(packed.ArchivePath)},
		Manifest: installerManifestBytes(t, manifest),
	}
	first, err := installer.Install(context.Background(), pkg)
	if err != nil {
		t.Fatalf("initial install: %v", err)
	}
	installer.ArchiveLimits = executor.ArchiveLimits{MaxEntries: 1}
	if _, err := installer.Replace(context.Background(), pkg); !errors.Is(err, artifact.ErrArchiveLimitExceeded) {
		t.Fatalf("replacement should fail at archive preflight, got %v", err)
	}
	active, err := store.Get(context.Background(), pkg.Type, pkg.Version)
	if err != nil {
		t.Fatalf("active generation after rejected replacement: %v", err)
	}
	if active.Digest != first.Installed.Digest {
		t.Fatalf("rejected replacement changed active digest: got %s want %s", active.Digest, first.Installed.Digest)
	}
	if _, err := os.Stat(filepath.Join(active.RootDir, "runtime-bin")); err != nil {
		t.Fatalf("last-known-good payload missing after limit rejection: %v", err)
	}
}
