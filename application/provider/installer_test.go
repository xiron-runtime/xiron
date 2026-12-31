package provider_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/xiron-runtime/xiron/application/internal/artifact"
	"github.com/xiron-runtime/xiron/application/provider"
	providerstore "github.com/xiron-runtime/xiron/application/provider/store"
	executorrt "github.com/xiron-runtime/xiron/shared/types/executor"
	providertypes "github.com/xiron-runtime/xiron/shared/types/provider"
)

func newInstaller(t *testing.T) (*provider.Installer, *providerstore.FileSystemStore) {
	t.Helper()
	store, err := providerstore.NewFileSystemStore(filepath.Join(t.TempDir(), "providers"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	return &provider.Installer{Store: store, Downloader: provider.NewHTTPDownloader()}, store
}

func writeSource(t *testing.T, name, version string, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	m := &providertypes.Manifest{
		APIVersion:   providertypes.APIVersion,
		Kind:         providertypes.Kind,
		Metadata:     providertypes.ManifestMetadata{Name: name, Version: version},
		Provider:     providertypes.ManifestProvider{ProtocolVersion: providertypes.ProtocolVersion},
		RuntimeKinds: []string{executorrt.RuntimeKindProcess},
		Protocols:    []string{executorrt.ProtocolV1, executorrt.ProtocolJSONV1},
		Platforms:    map[string]providertypes.Platform{"linux-amd64": {}},
		Build:        &providertypes.ManifestBuild{Command: "go build"},
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	files[providertypes.ManifestFile] = string(data)
	for rel, content := range files {
		path := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
	return dir
}

func TestInstallCommitsVerifiedArtifact(t *testing.T) {
	installer, _ := newInstaller(t)
	src := writeSource(t, "acme:proc", "1.0.0", map[string]string{"payload.bin": "hello"})

	res, err := installer.Install(context.Background(), &provider.Package{
		Name:     "acme:proc",
		Version:  "1.0.0",
		Registry: "local",
		Source:   src,
	})
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	if res.AlreadyPresent {
		t.Fatal("fresh install must not report already present")
	}
	installed := res.Installed
	if installed.Digest == "" {
		t.Fatal("digest is required")
	}
	if _, err := os.Stat(filepath.Join(installed.RootDir, provider.InstallFile)); err != nil {
		t.Fatalf("install record missing: %v", err)
	}
	rec, err := provider.ReadInstallRecord(filepath.Join(installed.RootDir, provider.InstallFile))
	if err != nil {
		t.Fatalf("read install record: %v", err)
	}
	if rec.Source != "local" {
		t.Fatalf("install record source = %q, want %q", rec.Source, "local")
	}
	if rec.Digest != installed.Digest {
		t.Fatalf("record digest %q != installed digest %q", rec.Digest, installed.Digest)
	}
	if installed.Manifest == nil || installed.Manifest.Build != nil {
		t.Fatalf("installed manifest must be sanitized (Build cleared), got %+v", installed.Manifest)
	}
	// The digest covers the committed tree minus the install record, so a
	// recomputation over the same exclusions must reproduce it.
	if err := os.Remove(filepath.Join(installed.RootDir, provider.InstallFile)); err != nil {
		t.Fatalf("remove install record: %v", err)
	}
	got, err := artifact.DigestTree(installed.RootDir)
	if err != nil {
		t.Fatalf("digest committed tree: %v", err)
	}
	if got != installed.Digest {
		t.Fatalf("committed tree digest %q != recorded digest %q", got, installed.Digest)
	}
}

func TestInstallIsIdempotentForIdenticalContent(t *testing.T) {
	installer, _ := newInstaller(t)
	src := writeSource(t, "acme:proc", "1.0.0", map[string]string{"payload.bin": "hello"})

	first, err := installer.Install(context.Background(), &provider.Package{Name: "acme:proc", Version: "1.0.0", Source: src})
	if err != nil {
		t.Fatalf("first install: %v", err)
	}
	second, err := installer.Install(context.Background(), &provider.Package{Name: "acme:proc", Version: "1.0.0", Source: src})
	if err != nil {
		t.Fatalf("second install: %v", err)
	}
	if !second.AlreadyPresent {
		t.Fatal("identical reinstall must report already present")
	}
	if second.Installed.Digest != first.Installed.Digest {
		t.Fatalf("digest changed: %s != %s", second.Installed.Digest, first.Installed.Digest)
	}
}

func TestInstallRejectsConflictingContent(t *testing.T) {
	installer, _ := newInstaller(t)
	src := writeSource(t, "acme:proc", "1.0.0", map[string]string{"payload.bin": "hello"})
	if _, err := installer.Install(context.Background(), &provider.Package{Name: "acme:proc", Version: "1.0.0", Source: src}); err != nil {
		t.Fatalf("first install: %v", err)
	}

	conflicting := writeSource(t, "acme:proc", "1.0.0", map[string]string{"payload.bin": "goodbye"})
	_, err := installer.Install(context.Background(), &provider.Package{Name: "acme:proc", Version: "1.0.0", Source: conflicting})
	if !errors.Is(err, provider.ErrIntegrityConflict) {
		t.Fatalf("conflicting reinstall error = %v, want ErrIntegrityConflict", err)
	}
}

func TestInstallVerifiesDeclaredDigest(t *testing.T) {
	installer, _ := newInstaller(t)
	src := writeSource(t, "acme:proc", "1.0.0", map[string]string{"payload.bin": "hello"})

	_, err := installer.Install(context.Background(), &provider.Package{
		Name:    "acme:proc",
		Version: "1.0.0",
		Source:  src,
		Digest:  "sha256:0000000000000000000000000000000000000000000000000000000000000000",
	})
	if !errors.Is(err, artifact.ErrChecksumMismatch) {
		t.Fatalf("declared digest mismatch error = %v, want ErrChecksumMismatch", err)
	}

	first, err := installer.Install(context.Background(), &provider.Package{Name: "acme:proc", Version: "1.0.0", Source: src})
	if err != nil {
		t.Fatalf("install to learn digest: %v", err)
	}
	verified, err := installer.Install(context.Background(), &provider.Package{
		Name:    "acme:proc",
		Version: "1.0.0",
		Source:  src,
		Digest:  first.Installed.Digest,
	})
	if err != nil {
		t.Fatalf("install with correct declared digest: %v", err)
	}
	if !verified.AlreadyPresent {
		t.Fatal("expected already-present for matching declared digest")
	}
}

func TestInstallDropsStaleInstallRecordFromSource(t *testing.T) {
	installer, _ := newInstaller(t)
	src := writeSource(t, "acme:proc", "1.0.0", map[string]string{
		"payload.bin":        "hello",
		provider.InstallFile: `{"provider":"acme:proc","version":"0.9.0","digest":"sha256:stale"}`,
	})

	res, err := installer.Install(context.Background(), &provider.Package{Name: "acme:proc", Version: "1.0.0", Source: src})
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	rec, err := provider.ReadInstallRecord(filepath.Join(res.Installed.RootDir, provider.InstallFile))
	if err != nil {
		t.Fatalf("read install record: %v", err)
	}
	if rec.Version != "1.0.0" || rec.Digest == "sha256:stale" {
		t.Fatalf("stale install record leaked into committed install: %+v", rec)
	}
}

func TestInstallRejectsManifestIdentityMismatch(t *testing.T) {
	installer, _ := newInstaller(t)
	src := writeSource(t, "acme:proc", "1.0.0", map[string]string{"payload.bin": "hello"})

	_, err := installer.Install(context.Background(), &provider.Package{Name: "acme:other", Version: "1.0.0", Source: src})
	if !errors.Is(err, provider.ErrManifestInvalid) {
		t.Fatalf("identity mismatch error = %v, want ErrManifestInvalid", err)
	}
	_, err = installer.Install(context.Background(), &provider.Package{Name: "acme:proc", Version: "2.0.0", Source: src})
	if !errors.Is(err, provider.ErrManifestInvalid) {
		t.Fatalf("version mismatch error = %v, want ErrManifestInvalid", err)
	}
}

func TestInstallCoexistsAcrossVersions(t *testing.T) {
	installer, store := newInstaller(t)
	ctx := context.Background()
	srcV1 := writeSource(t, "acme:proc", "1.0.0", map[string]string{"payload.bin": "v1"})
	srcV2 := writeSource(t, "acme:proc", "1.1.0", map[string]string{"payload.bin": "v2"})

	if _, err := installer.Install(ctx, &provider.Package{Name: "acme:proc", Version: "1.0.0", Source: srcV1}); err != nil {
		t.Fatalf("install 1.0.0: %v", err)
	}
	if _, err := installer.Install(ctx, &provider.Package{Name: "acme:proc", Version: "1.1.0", Source: srcV2}); err != nil {
		t.Fatalf("install 1.1.0: %v", err)
	}

	listed, err := store.List(ctx, "acme:proc")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(listed) != 2 {
		t.Fatalf("listed %d versions, want 2", len(listed))
	}
	if _, err := store.Get(ctx, "acme:proc", "1.0.0"); err != nil {
		t.Fatalf("get 1.0.0: %v", err)
	}
	if _, err := store.Get(ctx, "acme:proc", "1.1.0"); err != nil {
		t.Fatalf("get 1.1.0: %v", err)
	}
	if err := store.Remove(ctx, "acme:proc", "1.0.0"); err != nil {
		t.Fatalf("remove 1.0.0: %v", err)
	}
	if _, err := store.Get(ctx, "acme:proc", "1.0.0"); !errors.Is(err, provider.ErrNotFound) {
		t.Fatalf("get removed version error = %v, want ErrNotFound", err)
	}
	if _, err := store.Get(ctx, "acme:proc", "1.1.0"); err != nil {
		t.Fatalf("sibling version must survive removal: %v", err)
	}
}

func TestTamperedInstallNoLongerMatchesDigest(t *testing.T) {
	installer, _ := newInstaller(t)
	src := writeSource(t, "acme:proc", "1.0.0", map[string]string{"payload.bin": "hello"})
	res, err := installer.Install(context.Background(), &provider.Package{Name: "acme:proc", Version: "1.0.0", Source: src})
	if err != nil {
		t.Fatalf("install: %v", err)
	}

	payload := filepath.Join(res.Installed.RootDir, "payload.bin")
	if err := os.WriteFile(payload, []byte("tampered"), 0o644); err != nil {
		t.Fatalf("tamper payload: %v", err)
	}
	if err := os.Remove(filepath.Join(res.Installed.RootDir, provider.InstallFile)); err != nil {
		t.Fatalf("remove install record: %v", err)
	}
	got, err := artifact.DigestTree(res.Installed.RootDir)
	if err != nil {
		t.Fatalf("digest tree: %v", err)
	}
	if got == res.Installed.Digest {
		t.Fatal("tampered tree must not reproduce the recorded digest")
	}
}

func TestInstallFromSingleBinaryArtifactURLStreamsPayload(t *testing.T) {
	installer, _ := newInstaller(t)
	source := writeSource(t, "acme:proc", "1.0.0", map[string]string{})
	manifest, err := os.ReadFile(filepath.Join(source, provider.ManifestFile))
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("provider-single-binary-v1"), 1<<15)
	binary := filepath.Join(t.TempDir(), "runtime.bin")
	if err := os.WriteFile(binary, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	result, err := installer.Install(context.Background(), &provider.Package{
		Name:     "acme:proc",
		Version:  "1.0.0",
		Registry: "local",
		Manifest: manifest,
		Artifact: provider.Artifact{
			URL:  "file://" + binary,
			Name: "runtime.bin",
		},
	})
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(result.Installed.RootDir, "runtime.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("installed %d bytes, want %d", len(got), len(payload))
	}
	info, err := os.Stat(filepath.Join(result.Installed.RootDir, "runtime.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o777 != 0o644 {
		t.Fatalf("installed binary mode = %v, want 0644", info.Mode().Perm())
	}
}

func TestInstallRejectsUnsafeSingleBinaryArtifactName(t *testing.T) {
	installer, _ := newInstaller(t)
	source := writeSource(t, "acme:proc", "1.0.0", map[string]string{})
	manifest, err := os.ReadFile(filepath.Join(source, provider.ManifestFile))
	if err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(t.TempDir(), "runtime.bin")
	if err := os.WriteFile(binary, []byte("runtime"), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err = installer.Install(context.Background(), &provider.Package{
		Name:     "acme:proc",
		Version:  "1.0.0",
		Manifest: manifest,
		Artifact: provider.Artifact{URL: "file://" + binary, Name: "../outside.bin"},
	})
	if !errors.Is(err, artifact.ErrManifestInvalid) {
		t.Fatalf("Install error = %v, want artifact.ErrManifestInvalid", err)
	}
}

type fixedPathDownloader struct {
	path string
}

func (d fixedPathDownloader) Download(context.Context, string, string) (string, error) {
	return d.path, nil
}

func TestInstallRejectsSymlinkFromCustomDownloader(t *testing.T) {
	installer, _ := newInstaller(t)
	source := writeSource(t, "acme:proc", "1.0.0", map[string]string{})
	manifest, err := os.ReadFile(filepath.Join(source, provider.ManifestFile))
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside.bin")
	if err := os.WriteFile(outside, []byte("outside"), 0o644); err != nil {
		t.Fatal(err)
	}
	linkDir := t.TempDir()
	link := filepath.Join(linkDir, "runtime.bin")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("symbolic links are unavailable: %v", err)
	}
	installer.Downloader = fixedPathDownloader{path: link}

	_, err = installer.Install(context.Background(), &provider.Package{
		Name:     "acme:proc",
		Version:  "1.0.0",
		Manifest: manifest,
		Artifact: provider.Artifact{URL: "https://example.invalid/runtime.bin", Name: "runtime.bin"},
	})
	if !errors.Is(err, artifact.ErrManifestInvalid) {
		t.Fatalf("Install error = %v, want artifact.ErrManifestInvalid", err)
	}
	got, err := os.ReadFile(outside)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "outside" {
		t.Fatalf("symlink target changed to %q", got)
	}
}

type countingProviderDownloader struct {
	inner provider.Downloader
	calls int
}

func (d *countingProviderDownloader) Download(ctx context.Context, rawURL, expected string) (string, error) {
	d.calls++
	return d.inner.Download(ctx, rawURL, expected)
}

func TestProviderInstallerReusesVerifiedArchiveCASAcrossVersions(t *testing.T) {
	store, err := providerstore.NewFileSystemStore(filepath.Join(t.TempDir(), "providers"))
	if err != nil {
		t.Fatal(err)
	}
	downloader := &countingProviderDownloader{inner: provider.NewHTTPDownloader()}
	installer := &provider.Installer{Store: store, Downloader: downloader}

	srcV1 := writeSource(t, "acme:cached", "1.0.0", map[string]string{"payload.bin": "shared immutable payload"})
	manifestV1, err := os.ReadFile(filepath.Join(srcV1, providertypes.ManifestFile))
	if err != nil {
		t.Fatal(err)
	}
	payload := filepath.Join(srcV1, "payload.bin")
	digest, err := artifact.DigestFile(payload)
	if err != nil {
		t.Fatal(err)
	}
	first, err := installer.Install(context.Background(), &provider.Package{
		Name: "acme:cached", Version: "1.0.0", Registry: "local", Manifest: manifestV1,
		Artifact: provider.Artifact{URL: (&url.URL{Scheme: "file", Path: filepath.ToSlash(payload)}).String(), Name: "payload.bin", SHA256: digest},
	})
	if err != nil {
		t.Fatalf("first provider install: %v", err)
	}
	if first.AlreadyPresent || downloader.calls != 1 {
		t.Fatalf("first install = alreadyPresent %v, downloads %d; want fresh install and one download", first.AlreadyPresent, downloader.calls)
	}

	srcV2 := writeSource(t, "acme:cached", "1.0.1", map[string]string{"payload.bin": "shared immutable payload"})
	manifestV2, err := os.ReadFile(filepath.Join(srcV2, providertypes.ManifestFile))
	if err != nil {
		t.Fatal(err)
	}
	second, err := installer.Install(context.Background(), &provider.Package{
		Name: "acme:cached", Version: "1.0.1", Registry: "local", Manifest: manifestV2,
		Artifact: provider.Artifact{URL: (&url.URL{Scheme: "file", Path: filepath.ToSlash(filepath.Join(srcV2, "payload.bin"))}).String(), Name: "payload.bin", SHA256: digest},
	})
	if err != nil {
		t.Fatalf("second provider install: %v", err)
	}
	if second.AlreadyPresent || downloader.calls != 1 {
		t.Fatalf("second install = alreadyPresent %v, downloads %d; want fresh version from one shared download", second.AlreadyPresent, downloader.calls)
	}
	cas, err := artifact.NewFileCAS(filepath.Join(store.Root(), ".objects", "archives"))
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := cas.Lookup(context.Background(), digest); err != nil || !found {
		t.Fatalf("provider archive CAS lookup = found %v, err %v; want verified object", found, err)
	}
}
