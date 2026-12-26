package executor

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/xiron-runtime/xiron/application/internal/artifact"
)

func TestHTTPDownloaderHonorsCancellationForLocalSources(t *testing.T) {
	source := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(source, bytes.Repeat([]byte("payload"), 1024), 0o644); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "download.bin")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := NewHTTPDownloader().Download(ctx, "file://"+source, destination); !errors.Is(err, context.Canceled) {
		t.Fatalf("Download error = %v, want context.Canceled", err)
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cancelled local download created destination: %v", err)
	}
}

func TestHTTPDownloaderRejectsSymlinkedFileSource(t *testing.T) {
	source := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(source, []byte("trusted bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "source-link")
	if err := os.Symlink(source, link); err != nil {
		t.Skipf("symbolic links are unavailable: %v", err)
	}

	dst := filepath.Join(t.TempDir(), "download.bin")
	err := NewHTTPDownloader().Download(context.Background(), "file://"+link, dst)
	if !errors.Is(err, artifact.ErrManifestInvalid) {
		t.Fatalf("Download error = %v, want artifact.ErrManifestInvalid", err)
	}
	if _, err := os.Lstat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("download materialized symlink target: %v", err)
	}
}

func TestHTTPDownloaderRejectsNestedSymlinkAndCleansPartialDirectory(t *testing.T) {
	source := t.TempDir()
	if err := os.WriteFile(filepath.Join(source, "a-safe.txt"), []byte("safe"), 0o644); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("outside"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(source, "z-linked.txt")); err != nil {
		t.Skipf("symbolic links are unavailable: %v", err)
	}

	dst := filepath.Join(t.TempDir(), "download")
	err := NewHTTPDownloader().Download(context.Background(), "file://"+source, dst)
	if !errors.Is(err, artifact.ErrManifestInvalid) {
		t.Fatalf("Download error = %v, want artifact.ErrManifestInvalid", err)
	}
	if _, err := os.Lstat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial destination was not cleaned: %v", err)
	}
}

func TestCopyRegularFileRejectsSymlinkedDestination(t *testing.T) {
	source := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(source, []byte("replacement"), 0o644); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside.bin")
	if err := os.WriteFile(outside, []byte("do not modify"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "destination-link")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("symbolic links are unavailable: %v", err)
	}

	if err := copyRegularFile(context.Background(), source, link, 0o644); !errors.Is(err, artifact.ErrManifestInvalid) {
		t.Fatalf("copyRegularFile error = %v, want artifact.ErrManifestInvalid", err)
	}
	got, err := os.ReadFile(outside)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "do not modify" {
		t.Fatalf("symlink target changed to %q", got)
	}
}

func TestPlaceBinaryCopiesLargeRegularFile(t *testing.T) {
	stage := t.TempDir()
	source := filepath.Join(t.TempDir(), "runtime.bin")
	payload := bytes.Repeat([]byte("xiron-runtime-v1"), 1<<17)
	if err := os.WriteFile(source, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	if err := placeBinary(context.Background(), source, stage, "runtime-bin"); err != nil {
		t.Fatalf("placeBinary: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(stage, "runtime-bin"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("copied %d bytes, want %d", len(got), len(payload))
	}
	info, err := os.Stat(filepath.Join(stage, "runtime-bin"))
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("binary mode %v is not executable", info.Mode().Perm())
	}
}

func TestPlaceBinaryRejectsSymlinkSource(t *testing.T) {
	payload := filepath.Join(t.TempDir(), "payload.bin")
	if err := os.WriteFile(payload, []byte("binary"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "payload-link")
	if err := os.Symlink(payload, link); err != nil {
		t.Skipf("symbolic links are unavailable: %v", err)
	}

	if err := placeBinary(context.Background(), link, t.TempDir(), "runtime-bin"); !errors.Is(err, artifact.ErrManifestInvalid) {
		t.Fatalf("placeBinary error = %v, want artifact.ErrManifestInvalid", err)
	}
}

func TestCopyDirStagePreservesArtifactStagingTree(t *testing.T) {
	stage := t.TempDir()
	source := filepath.Join(stage, ".artifact")
	nested := filepath.Join(source, ".artifact")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatal(err)
	}
	payload := []byte("nested artifact payload")
	if err := os.WriteFile(filepath.Join(nested, "payload.bin"), payload, 0o644); err != nil {
		t.Fatal(err)
	}

	if err := copyDirStage(context.Background(), source, stage); err != nil {
		t.Fatalf("copyDirStage: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(stage, ".artifact", "payload.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("materialized payload = %q, want %q", got, payload)
	}
	original, err := os.ReadFile(filepath.Join(source, ".artifact", "payload.bin"))
	if err != nil {
		t.Fatalf("downloaded .artifact tree was not retained: %v", err)
	}
	if !bytes.Equal(original, payload) {
		t.Fatalf("retained artifact payload = %q, want %q", original, payload)
	}
}
