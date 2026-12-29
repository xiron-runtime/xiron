package artifact

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func writeTestArchiveSource(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source.txt")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestDigestFileAndBytesAgree(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "artifact.bin")
	data := []byte("xiron provider artifact")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	fromFile, err := DigestFile(path)
	if err != nil {
		t.Fatalf("DigestFile: %v", err)
	}
	if fromFile != DigestBytes(data) {
		t.Fatalf("DigestFile %q != DigestBytes %q", fromFile, DigestBytes(data))
	}
	if len(fromFile) != len("sha256:")+64 {
		t.Fatalf("digest %q is not sha256:<64 hex>", fromFile)
	}
}

func TestVerifySHA256ContextHonorsCancellation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "artifact.bin")
	if err := os.WriteFile(path, bytes.Repeat([]byte("payload"), 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	digest, err := DigestFile(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := VerifySHA256Context(ctx, path, digest); !errors.Is(err, context.Canceled) {
		t.Fatalf("VerifySHA256Context error = %v, want context.Canceled", err)
	}
}

func TestVerifySHA256(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(path, []byte("payload"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	good, err := DigestFile(path)
	if err != nil {
		t.Fatalf("DigestFile: %v", err)
	}

	if err := VerifySHA256(path, good); err != nil {
		t.Fatalf("prefixed digest should verify: %v", err)
	}
	if err := VerifySHA256(path, good[len("sha256:"):]); err != nil {
		t.Fatalf("bare hex digest should verify: %v", err)
	}
	if err := VerifySHA256(path, "sha256:"+string(bytes.Repeat([]byte("a"), 64))); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("wrong digest: want ErrChecksumMismatch, got %v", err)
	}
	if err := VerifySHA256(path, ""); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("empty digest: want ErrChecksumMismatch, got %v", err)
	}
	if err := VerifySHA256(path, "sha256:abc"); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("malformed digest: want ErrChecksumMismatch, got %v", err)
	}
	if err := VerifySHA256(filepath.Join(dir, "missing"), good); err == nil || errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("missing file: want unwrapped I/O error, got %v", err)
	}
}

func TestIsArchive(t *testing.T) {
	dir := t.TempDir()
	plain := filepath.Join(dir, "plain.txt")
	if err := os.WriteFile(plain, []byte("not an archive"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if IsArchive(plain) {
		t.Fatalf("plain file reported as archive")
	}
	if IsArchive(filepath.Join(dir, "missing")) {
		t.Fatalf("missing file reported as archive")
	}

	archive := filepath.Join(dir, "a.tar.gz")
	writeTarGz(t, archive, map[string]string{"runtime.json": "{}"})
	if !IsArchive(archive) {
		t.Fatalf("tar.gz not detected as archive")
	}
}

func TestExtractTarGzStripsCommonPrefix(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "pkg.tar.gz")
	writeTarGz(t, archive, map[string]string{
		"process-1.0.0/provider.runtime.json": "{}",
		"process-1.0.0/bin/process":           "binary",
	})

	dst := filepath.Join(dir, "out")
	if err := ExtractTarGz(archive, dst); err != nil {
		t.Fatalf("ExtractTarGz: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dst, "provider.runtime.json")); err != nil {
		t.Fatalf("expected stripped payload: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dst, "bin", "process")); err != nil {
		t.Fatalf("expected nested payload: %v", err)
	}
}

func TestExtractTarGzAcceptsCanonicalFlatArchive(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "flat.tar.gz")
	writeArchiveEntries(t, archive, []archiveEntry{
		{header: tar.Header{Name: "runtime.json", Mode: 0o644, Size: 2}, body: "{}"},
		{header: tar.Header{Name: "bin/runtime", Mode: 0o755, Size: 3}, body: "run"},
	})

	dst := filepath.Join(dir, "out")
	if err := ExtractTarGz(archive, dst); err != nil {
		t.Fatalf("ExtractTarGz flat archive: %v", err)
	}
	manifest, err := os.ReadFile(filepath.Join(dst, "runtime.json"))
	if err != nil || string(manifest) != "{}" {
		t.Fatalf("flat manifest = %q, err %v", manifest, err)
	}
	payload, err := os.ReadFile(filepath.Join(dst, "bin", "runtime"))
	if err != nil || string(payload) != "run" {
		t.Fatalf("flat payload = %q, err %v", payload, err)
	}
}

func TestExtractTarGzStreamsLargeFile(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "large.tar.gz")
	body := bytes.Repeat([]byte("xiron-runtime-payload-"), 1<<18)
	writeArchiveEntries(t, archive, []archiveEntry{
		{header: tar.Header{Name: "package/bin/runtime", Mode: 0o755}, body: string(body)},
	})

	dst := filepath.Join(dir, "out")
	if err := ExtractTarGz(archive, dst); err != nil {
		t.Fatalf("ExtractTarGz large file: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dst, "bin", "runtime"))
	if err != nil {
		t.Fatalf("read extracted file: %v", err)
	}
	if !bytes.Equal(got, body) {
		t.Fatalf("extracted payload differs: got %d bytes, want %d", len(got), len(body))
	}
}

func TestExtractTarGzRejectsTraversal(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "evil.tar.gz")
	// A top-level directory is the discovery prefix, so the escaping entry
	// survives prefix stripping and must be rejected.
	writeTarGz(t, archive, map[string]string{"a/../../escape": "nope"})

	if err := ExtractTarGz(archive, filepath.Join(dir, "out")); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("want ErrManifestInvalid, got %v", err)
	}
}

func TestExtractTarGzRejectsSymlinkEntries(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(dir, "outside.txt")
	if err := os.WriteFile(outside, []byte("keep"), 0o644); err != nil {
		t.Fatalf("write outside file: %v", err)
	}
	archive := filepath.Join(dir, "symlink.tar.gz")
	writeArchiveEntries(t, archive, []archiveEntry{
		{header: tar.Header{Name: "pkg/", Typeflag: tar.TypeDir, Mode: 0o755}},
		{header: tar.Header{Name: "pkg/link", Typeflag: tar.TypeSymlink, Linkname: outside, Mode: 0o777}},
	})

	dst := filepath.Join(dir, "out")
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatalf("mkdir destination: %v", err)
	}
	extractErr := ExtractTarGz(archive, dst)
	if _, statErr := os.Lstat(filepath.Join(dst, "link")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("symlink entry was created: %v", statErr)
	}
	data, err := os.ReadFile(outside)
	if err != nil {
		t.Fatalf("read outside file: %v", err)
	}
	if string(data) != "keep" {
		t.Fatalf("outside file changed to %q", data)
	}
	if !errors.Is(extractErr, ErrManifestInvalid) {
		t.Fatalf("symlink entry: want ErrManifestInvalid, got %v", extractErr)
	}
}

func TestExtractTarGzRejectsNonRegularEntries(t *testing.T) {
	cases := []struct {
		name     string
		typeflag byte
		linkname string
	}{
		{name: "hardlink", typeflag: tar.TypeLink, linkname: "pkg/target"},
		{name: "character device", typeflag: tar.TypeChar},
		{name: "fifo", typeflag: tar.TypeFifo},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			archive := filepath.Join(dir, "special.tar.gz")
			writeArchiveEntries(t, archive, []archiveEntry{
				{header: tar.Header{Name: "pkg/target", Mode: 0o644, Size: 4}, body: "data"},
				{header: tar.Header{Name: "pkg/entry", Typeflag: tc.typeflag, Linkname: tc.linkname, Mode: 0o644}},
			})

			dst := filepath.Join(dir, "out")
			if err := os.MkdirAll(dst, 0o755); err != nil {
				t.Fatalf("mkdir destination: %v", err)
			}
			if err := ExtractTarGz(archive, dst); !errors.Is(err, ErrManifestInvalid) {
				t.Fatalf("%s entry: want ErrManifestInvalid, got %v", tc.name, err)
			}
			if _, err := os.Lstat(filepath.Join(dst, "entry")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s entry was created: %v", tc.name, err)
			}
		})
	}
}

func TestExtractTarGzRejectsNamesOutsideDestination(t *testing.T) {
	names := []string{
		"/absolute/escape",
		"../escape",
		"./escape",
		"./pkg/file",
		"pkg/./escape",
		"pkg/../escape",
		"pkg/sub/../../escape",
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			archive := filepath.Join(dir, "traversal.tar.gz")
			writeArchiveEntries(t, archive, []archiveEntry{
				{header: tar.Header{Name: name, Mode: 0o644, Size: 3}, body: "bad"},
			})

			dst := filepath.Join(dir, "out")
			if err := os.MkdirAll(dst, 0o755); err != nil {
				t.Fatalf("mkdir destination: %v", err)
			}
			if err := ExtractTarGz(archive, dst); !errors.Is(err, ErrManifestInvalid) {
				t.Fatalf("name %q: want ErrManifestInvalid, got %v", name, err)
			}
		})
	}
}

func TestExtractTarGzRejectsWriteThroughSymlinkedParent(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(dir, "outside")
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatalf("mkdir outside: %v", err)
	}
	dst := filepath.Join(dir, "out")
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatalf("mkdir destination: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(dst, "link")); err != nil {
		t.Fatalf("symlink parent: %v", err)
	}

	archive := filepath.Join(dir, "parent.tar.gz")
	writeArchiveEntries(t, archive, []archiveEntry{
		{header: tar.Header{Name: "pkg/link/payload", Mode: 0o644, Size: 3}, body: "bad"},
	})
	err := ExtractTarGz(archive, dst)
	if _, statErr := os.Stat(filepath.Join(outside, "payload")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("wrote through symlinked parent: %v", statErr)
	}
	if !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("symlinked parent: want ErrManifestInvalid, got %v", err)
	}
}

func TestExtractTarGzRejectsWriteThroughSymlinkFile(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(dir, "outside.txt")
	if err := os.WriteFile(outside, []byte("keep"), 0o644); err != nil {
		t.Fatalf("write outside file: %v", err)
	}
	dst := filepath.Join(dir, "out")
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatalf("mkdir destination: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(dst, "link")); err != nil {
		t.Fatalf("symlink file: %v", err)
	}

	archive := filepath.Join(dir, "file.tar.gz")
	writeArchiveEntries(t, archive, []archiveEntry{
		{header: tar.Header{Name: "pkg/link", Mode: 0o644, Size: 3}, body: "bad"},
	})
	extractErr := ExtractTarGz(archive, dst)
	data, err := os.ReadFile(outside)
	if err != nil {
		t.Fatalf("read outside file: %v", err)
	}
	if string(data) != "keep" {
		t.Fatalf("outside file changed to %q", data)
	}
	if !errors.Is(extractErr, ErrManifestInvalid) {
		t.Fatalf("symlinked file: want ErrManifestInvalid, got %v", extractErr)
	}
}

func TestExtractTarGzRejectsSymlinkedDestination(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(dir, "outside")
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatalf("mkdir outside: %v", err)
	}
	dst := filepath.Join(dir, "out")
	if err := os.Symlink(outside, dst); err != nil {
		t.Fatalf("symlink destination: %v", err)
	}

	archive := filepath.Join(dir, "destination.tar.gz")
	writeArchiveEntries(t, archive, []archiveEntry{
		{header: tar.Header{Name: "pkg/file", Mode: 0o644, Size: 3}, body: "bad"},
	})
	err := ExtractTarGz(archive, dst)
	if _, statErr := os.Stat(filepath.Join(outside, "file")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("wrote through symlinked destination: %v", statErr)
	}
	if !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("symlinked destination: want ErrManifestInvalid, got %v", err)
	}
}

func TestExtractTarGzAllowsDirectoryEntries(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "dirs.tar.gz")
	writeArchiveEntries(t, archive, []archiveEntry{
		{header: tar.Header{Name: "pkg/", Typeflag: tar.TypeDir, Mode: 0o755}},
		{header: tar.Header{Name: "pkg/bin/", Typeflag: tar.TypeDir, Mode: 0o755}},
		{header: tar.Header{Name: "pkg/bin/tool", Mode: 0o755, Size: 3}, body: "run"},
	})

	dst := filepath.Join(dir, "out")
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatalf("mkdir destination: %v", err)
	}
	if err := ExtractTarGz(archive, dst); err != nil {
		t.Fatalf("ExtractTarGz: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dst, "bin", "tool")); err != nil {
		t.Fatalf("expected nested payload: %v", err)
	}
}

type cancelDuringArchiveRead struct {
	cancel context.CancelFunc
	reads  int
}

func (r *cancelDuringArchiveRead) Read(p []byte) (int, error) {
	if r.reads > 0 {
		return 0, errors.New("archive reader called after cancellation")
	}
	r.reads++
	r.cancel()
	return copy(p, []byte("first")), nil
}

func TestCopyArchiveEntryStopsWhenCancelledDuringBody(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	source := &cancelDuringArchiveRead{cancel: cancel}
	var destination bytes.Buffer

	n, err := copyArchiveEntry(ctx, &destination, source, 10)
	if n != 5 || !errors.Is(err, context.Canceled) {
		t.Fatalf("copyArchiveEntry = (%d, %v), want (5, context.Canceled)", n, err)
	}
	if got := destination.String(); got != "first" {
		t.Fatalf("copied body = %q, want only first chunk", got)
	}
	if source.reads != 1 {
		t.Fatalf("archive reader calls = %d, want 1", source.reads)
	}
}

func TestContextAwareTreeOperationsStopWhenCancelled(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	destination := filepath.Join(root, "destination")
	if err := os.MkdirAll(filepath.Join(source, "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "nested", "payload"), []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(destination, 0o755); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := DigestTreeExcludingContext(ctx, source); !errors.Is(err, context.Canceled) {
		t.Fatalf("DigestTreeExcludingContext error = %v, want context.Canceled", err)
	}
	if err := CopyDirContext(ctx, source, destination); !errors.Is(err, context.Canceled) {
		t.Fatalf("CopyDirContext error = %v, want context.Canceled", err)
	}
	if err := CopyFileContext(ctx, filepath.Join(source, "nested", "payload"), filepath.Join(destination, "payload"), 0o600); !errors.Is(err, context.Canceled) {
		t.Fatalf("CopyFileContext error = %v, want context.Canceled", err)
	}
	entries, err := os.ReadDir(destination)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("cancelled tree operations created destination entries: %v", entries)
	}
}

func TestDigestTreeIsDeterministicAndPathSensitive(t *testing.T) {
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "provider.runtime.json"), []byte("{}"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(src, "bin"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(src, "bin", "process"), []byte("binary"), 0o755); err != nil {
		t.Fatalf("write: %v", err)
	}

	first, err := DigestTree(src)
	if err != nil {
		t.Fatalf("DigestTree: %v", err)
	}
	second, err := DigestTree(src)
	if err != nil {
		t.Fatalf("DigestTree: %v", err)
	}
	if first != second {
		t.Fatalf("DigestTree is not deterministic: %q != %q", first, second)
	}

	// The same bytes under a different name must hash differently.
	other := t.TempDir()
	if err := os.MkdirAll(filepath.Join(other, "bin"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(other, "bin", "renamed"), []byte("binary"), 0o755); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := os.WriteFile(filepath.Join(other, "provider.runtime.json"), []byte("{}"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	moved, err := DigestTree(other)
	if err != nil {
		t.Fatalf("DigestTree: %v", err)
	}
	if moved == first {
		t.Fatalf("DigestTree ignored a renamed file")
	}
}

type archiveEntry struct {
	header tar.Header
	body   string
}

func writeArchiveEntries(t *testing.T, path string, entries []archiveEntry) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	gw := gzip.NewWriter(f)
	tw := tar.NewWriter(gw)
	for _, entry := range entries {
		hdr := entry.header
		hdr.Size = int64(len(entry.body))
		if err := tw.WriteHeader(&hdr); err != nil {
			t.Fatalf("write header: %v", err)
		}
		if _, err := tw.Write([]byte(entry.body)); err != nil {
			t.Fatalf("write body: %v", err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("close gzip: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close file: %v", err)
	}
}

func writeTarGz(t *testing.T, path string, files map[string]string) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	gw := gzip.NewWriter(f)
	tw := tar.NewWriter(gw)
	for name, body := range files {
		hdr := &tar.Header{Name: name, Mode: 0o644, Size: int64(len(body))}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write header: %v", err)
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			t.Fatalf("write body: %v", err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("close gzip: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close file: %v", err)
	}
}

func TestDigestTreeRejectsSymlinkedFile(t *testing.T) {
	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("outside"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "linked.txt")); err != nil {
		t.Skipf("symbolic links are unavailable: %v", err)
	}

	if _, err := DigestTree(root); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("DigestTree error = %v, want ErrManifestInvalid", err)
	}
}

func TestDigestTreeRejectsSymlinkedDirectory(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "payload.txt"), []byte("outside"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "linked")); err != nil {
		t.Skipf("symbolic links are unavailable: %v", err)
	}

	if _, err := DigestTree(root); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("DigestTree error = %v, want ErrManifestInvalid", err)
	}
}

func TestDigestTreeRejectsSymlinkedRoot(t *testing.T) {
	target := t.TempDir()
	link := filepath.Join(t.TempDir(), "root-link")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symbolic links are unavailable: %v", err)
	}

	if _, err := DigestTree(link); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("DigestTree error = %v, want ErrManifestInvalid", err)
	}
	if _, err := DigestTree(link + string(os.PathSeparator)); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("DigestTree with trailing separator error = %v, want ErrManifestInvalid", err)
	}
}

func TestCopyDirRejectsSymlinkedFileAndDirectory(t *testing.T) {
	t.Run("file", func(t *testing.T) {
		source := t.TempDir()
		destination := t.TempDir()
		outside := filepath.Join(t.TempDir(), "outside.txt")
		if err := os.WriteFile(outside, []byte("outside"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(source, "linked.txt")); err != nil {
			t.Skipf("symbolic links are unavailable: %v", err)
		}

		if err := CopyDir(source, destination); !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("CopyDir error = %v, want ErrManifestInvalid", err)
		}
		if _, err := os.Lstat(filepath.Join(destination, "linked.txt")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("copier materialized a symbolic-link target: %v", err)
		}
	})

	t.Run("directory", func(t *testing.T) {
		source := t.TempDir()
		destination := t.TempDir()
		outside := t.TempDir()
		if err := os.WriteFile(filepath.Join(outside, "payload.txt"), []byte("outside"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(source, "linked")); err != nil {
			t.Skipf("symbolic links are unavailable: %v", err)
		}

		if err := CopyDir(source, destination); !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("CopyDir error = %v, want ErrManifestInvalid", err)
		}
		if _, err := os.Lstat(filepath.Join(destination, "linked")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("copier materialized a symbolic-link directory: %v", err)
		}
	})
}

func TestCopyDirPreservesExecutableBit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not expose Unix executable permission bits")
	}
	source := t.TempDir()
	destination := t.TempDir()
	payload := []byte("executable payload")
	sourcePath := filepath.Join(source, "runtime")
	if err := os.WriteFile(sourcePath, payload, 0o755); err != nil {
		t.Fatal(err)
	}

	if err := CopyDir(source, destination); err != nil {
		t.Fatalf("CopyDir: %v", err)
	}
	copiedPath := filepath.Join(destination, "runtime")
	got, err := os.ReadFile(copiedPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("copied content = %q, want %q", got, payload)
	}
	info, err := os.Stat(copiedPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("copied file mode %v lost its executable bit", info.Mode().Perm())
	}
}

func TestDigestTreeDoesNotIncludeExecutableModeInLegacyIdentity(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "runtime")
	if err := os.WriteFile(path, []byte("runtime-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	before, err := DigestTree(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o755); err != nil {
		t.Fatal(err)
	}
	after, err := DigestTree(root)
	if err != nil {
		t.Fatal(err)
	}
	if after != before {
		t.Fatalf("executable-mode change altered legacy tree identity: before %s, after %s", before, after)
	}
}

func TestCopyDirRejectsSymlinkedRoot(t *testing.T) {
	target := t.TempDir()
	destination := t.TempDir()
	link := filepath.Join(t.TempDir(), "source-link")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symbolic links are unavailable: %v", err)
	}

	if err := CopyDir(link, destination); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("CopyDir error = %v, want ErrManifestInvalid", err)
	}
}

func TestCopyFileStreamsRegularContent(t *testing.T) {
	sourceDir := t.TempDir()
	destinationDir := t.TempDir()
	source := filepath.Join(sourceDir, "large.bin")
	destination := filepath.Join(destinationDir, "copied.bin")
	payload := bytes.Repeat([]byte("xiron-v1-streamed-artifact"), 1<<15)
	if err := os.WriteFile(source, payload, 0o600); err != nil {
		t.Fatal(err)
	}

	if err := CopyFile(source, destination, 0o644); err != nil {
		t.Fatalf("CopyFile: %v", err)
	}
	got, err := os.ReadFile(destination)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("copied %d bytes, want %d", len(got), len(payload))
	}
}

func TestCopyFileRejectsSymlinkedSourceAndDestination(t *testing.T) {
	t.Run("source", func(t *testing.T) {
		outside := filepath.Join(t.TempDir(), "payload.bin")
		if err := os.WriteFile(outside, []byte("outside"), 0o644); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(t.TempDir(), "source-link")
		if err := os.Symlink(outside, link); err != nil {
			t.Skipf("symbolic links are unavailable: %v", err)
		}
		destination := filepath.Join(t.TempDir(), "destination.bin")
		if err := CopyFile(link, destination, 0o644); !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("CopyFile error = %v, want ErrManifestInvalid", err)
		}
		if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination was created after source rejection: %v", err)
		}
	})

	t.Run("destination", func(t *testing.T) {
		source := filepath.Join(t.TempDir(), "source.bin")
		if err := os.WriteFile(source, []byte("source"), 0o644); err != nil {
			t.Fatal(err)
		}
		outside := filepath.Join(t.TempDir(), "outside.bin")
		if err := os.WriteFile(outside, []byte("unchanged"), 0o644); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(t.TempDir(), "destination-link")
		if err := os.Symlink(outside, link); err != nil {
			t.Skipf("symbolic links are unavailable: %v", err)
		}
		if err := CopyFile(source, link, 0o644); !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("CopyFile error = %v, want ErrManifestInvalid", err)
		}
		got, err := os.ReadFile(outside)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "unchanged" {
			t.Fatalf("symlink target changed to %q", got)
		}
	})
}

func TestDigestTreeExcludingMetadata(t *testing.T) {
	root := t.TempDir()
	payload := filepath.Join(root, "bin", "runtime")
	if err := os.MkdirAll(filepath.Dir(payload), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(payload, []byte("immutable payload"), 0o755); err != nil {
		t.Fatal(err)
	}
	before, err := DigestTree(root)
	if err != nil {
		t.Fatalf("DigestTree before metadata: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "install.json"), []byte("{\"digest\":\"record\"}"), 0o644); err != nil {
		t.Fatal(err)
	}
	after, err := DigestTreeExcluding(root, "install.json")
	if err != nil {
		t.Fatalf("DigestTreeExcluding: %v", err)
	}
	if after != before {
		t.Fatalf("payload digest changed after metadata: before=%s after=%s", before, after)
	}
	if _, err := DigestTreeExcluding(root, "../runtime"); err == nil {
		t.Fatal("parent traversal exclusion accepted")
	}
	if _, err := DigestTreeExcluding(root, "bin/../bin/runtime"); err == nil {
		t.Fatal("non-normalized exclusion accepted")
	}
}

func TestExtractTarGzWithLimitsRejectsBeforeWriting(t *testing.T) {
	tests := []struct {
		name   string
		limits ArchiveLimits
	}{
		{name: "entry count", limits: ArchiveLimits{MaxEntries: 1}},
		{name: "aggregate expanded bytes", limits: ArchiveLimits{MaxTotalBytes: 4}},
		{name: "individual file bytes", limits: ArchiveLimits{MaxFileBytes: 2}},
		{name: "path bytes", limits: ArchiveLimits{MaxPathBytes: 5}},
		{name: "path depth", limits: ArchiveLimits{MaxPathDepth: 1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			archive := filepath.Join(dir, "bounded.tar.gz")
			writeArchiveEntries(t, archive, []archiveEntry{
				{header: tar.Header{Name: "pkg/bin/runtime", Mode: 0o755}, body: "123"},
				{header: tar.Header{Name: "pkg/data", Mode: 0o644}, body: "45"},
			})
			dst := filepath.Join(dir, "out")
			err := ExtractTarGzWithLimits(archive, dst, tc.limits)
			if !errors.Is(err, ErrArchiveLimitExceeded) {
				t.Fatalf("want ErrArchiveLimitExceeded, got %v", err)
			}
			if _, statErr := os.Stat(filepath.Join(dst, "bin", "runtime")); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("preflight wrote destination content before rejecting archive: %v", statErr)
			}
			if _, statErr := os.Lstat(dst); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("preflight created destination before rejecting archive: %v", statErr)
			}
		})
	}
}

func TestExtractTarGzWithLimitsAcceptsExactBoundaries(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "exact.tar.gz")
	writeArchiveEntries(t, archive, []archiveEntry{
		{header: tar.Header{Name: "pkg/bin/runtime", Mode: 0o755}, body: "123"},
		{header: tar.Header{Name: "pkg/data", Mode: 0o644}, body: "45"},
	})
	dst := filepath.Join(dir, "out")
	limits := ArchiveLimits{MaxEntries: 2, MaxTotalBytes: 5, MaxFileBytes: 3, MaxPathBytes: len("pkg/bin/runtime"), MaxPathDepth: 3}
	if err := ExtractTarGzWithLimits(archive, dst, limits); err != nil {
		t.Fatalf("exact limits should accept archive: %v", err)
	}
}

func TestExtractTarGzWithLimitsRejectsNegativeConfiguration(t *testing.T) {
	err := ExtractTarGzWithLimits("unused", "unused", ArchiveLimits{MaxTotalBytes: -1})
	if !errors.Is(err, ErrArchiveLimitExceeded) {
		t.Fatalf("want ErrArchiveLimitExceeded, got %v", err)
	}
}

func TestExtractTarGzContextWithLimitsHonorsCancellationBeforeWrites(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "cancelled.tar.gz")
	writeArchiveEntries(t, archive, []archiveEntry{
		{header: tar.Header{Name: "pkg/bin/runtime", Mode: 0o755}, body: "payload"},
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dst := filepath.Join(dir, "out")
	err := ExtractTarGzContextWithLimits(ctx, archive, dst, ArchiveLimits{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if _, statErr := os.Lstat(dst); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("cancelled extraction created destination: %v", statErr)
	}
}

func TestExtractTarGzPreflightRejectsDuplicateAndConflictingPaths(t *testing.T) {
	tests := []struct {
		name    string
		entries []archiveEntry
	}{
		{
			name: "duplicate path",
			entries: []archiveEntry{
				{header: tar.Header{Name: "pkg/config.json", Mode: 0o644}, body: "{}"},
				{header: tar.Header{Name: "pkg/config.json", Mode: 0o644}, body: "{}"},
			},
		},
		{
			name: "file used as parent",
			entries: []archiveEntry{
				{header: tar.Header{Name: "pkg/node", Mode: 0o644}, body: "file"},
				{header: tar.Header{Name: "pkg/node/child", Mode: 0o644}, body: "child"},
			},
		},
		{
			name: "file replaces existing directory subtree",
			entries: []archiveEntry{
				{header: tar.Header{Name: "pkg/node/child", Mode: 0o644}, body: "child"},
				{header: tar.Header{Name: "pkg/node", Mode: 0o644}, body: "file"},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			archive := filepath.Join(dir, "invalid.tar.gz")
			writeArchiveEntries(t, archive, tc.entries)
			dst := filepath.Join(dir, "out")
			if err := ExtractTarGz(archive, dst); !errors.Is(err, ErrManifestInvalid) {
				t.Fatalf("ExtractTarGz error = %v, want ErrManifestInvalid", err)
			}
			if _, err := os.Lstat(dst); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("preflight modified destination before rejecting archive: %v", err)
			}
		})
	}
}

func TestExtractTarGzContextWithLimitsAcceptsNilContext(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "nil-context.tar.gz")
	writeArchiveEntries(t, archive, []archiveEntry{
		{header: tar.Header{Name: "pkg/runtime", Mode: 0o644}, body: "payload"},
	})
	dst := filepath.Join(dir, "out")
	if err := ExtractTarGzContextWithLimits(nil, archive, dst, ArchiveLimits{}); err != nil {
		t.Fatalf("nil context should use Background: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(dst, "runtime")); err != nil || string(got) != "payload" {
		t.Fatalf("extracted payload = %q, err=%v", got, err)
	}
}

func TestExtractTarGzAtRootVerifiesDigestForLargeArchive(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "large-package.tar.gz")
	payloadBytes := make([]byte, 256<<10)
	if _, err := rand.Read(payloadBytes); err != nil {
		t.Fatal(err)
	}
	payload := string(payloadBytes)
	writeTarGz(t, archive, map[string]string{"pkg/bin/runtime": payload})
	digest, err := DigestFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(dir, "stage")
	if err := os.Mkdir(destination, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(destination)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := ExtractTarGzContextWithLimitsAtRootAndDigest(context.Background(), archive, root, ArchiveLimits{}, digest); err != nil {
		t.Fatalf("digest-enforced extraction: %v", err)
	}
	got, err := root.ReadFile("bin/runtime")
	if err != nil || string(got) != payload {
		t.Fatalf("extracted payload length=%d err=%v", len(got), err)
	}
}

func TestExtractTarGzAtRootRejectsDigestMismatchBeforePublish(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "package.tar.gz")
	writeTarGz(t, archive, map[string]string{"pkg/bin/runtime": "payload"})
	destination := filepath.Join(dir, "stage")
	if err := os.Mkdir(destination, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(destination)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	want := "sha256:" + strings.Repeat("0", 64)
	err = ExtractTarGzContextWithLimitsAtRootAndDigest(context.Background(), archive, root, ArchiveLimits{}, want)
	if !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("error = %v, want ErrChecksumMismatch", err)
	}
	if got, readErr := root.ReadFile("bin/runtime"); readErr != nil || string(got) != "payload" {
		t.Fatalf("staged bytes = %q, err=%v", got, readErr)
	}
}
func TestExtractTarGzAtRootStaysAnchoredAfterPathReplacement(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "package.tar.gz")
	writeTarGz(t, archive, map[string]string{"pkg/bin/runtime": "anchored"})
	destination := filepath.Join(dir, "stage")
	if err := os.Mkdir(destination, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(destination)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	moved := filepath.Join(dir, "original-stage")
	if err := os.Rename(destination, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(destination, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := ExtractTarGzContextWithLimitsAtRoot(context.Background(), archive, root, ArchiveLimits{}); err != nil {
		t.Fatalf("extract through retained root: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(moved, "bin", "runtime")); err != nil || string(got) != "anchored" {
		t.Fatalf("original stage payload = %q, err=%v", got, err)
	}
	if _, err := os.Stat(filepath.Join(destination, "bin", "runtime")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("replacement stage received extracted payload: %v", err)
	}
}

func TestExtractTarGzRejectsCompressedArchiveAboveLimitBeforeDestinationCreation(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "bounded.tar.gz")
	writeTarGz(t, archive, map[string]string{"pkg/file": "payload"})
	info, err := os.Stat(archive)
	if err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(dir, "out")
	err = ExtractTarGzContextWithLimits(context.Background(), archive, dst, ArchiveLimits{MaxArchiveBytes: info.Size() - 1})
	if !errors.Is(err, ErrArchiveLimitExceeded) {
		t.Fatalf("extraction error = %v, want ErrArchiveLimitExceeded", err)
	}
	if _, err := os.Lstat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("destination was created before compressed-size rejection: %v", err)
	}
}

func TestExtractTarGzAcceptsCompressedArchiveAtExactLimit(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "exact-limit.tar.gz")
	writeTarGz(t, archive, map[string]string{"pkg/file": "payload"})
	info, err := os.Stat(archive)
	if err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(dir, "out")
	if err := ExtractTarGzContextWithLimits(context.Background(), archive, dst, ArchiveLimits{MaxArchiveBytes: info.Size()}); err != nil {
		t.Fatalf("archive at exact compressed-size limit rejected: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(dst, "file")); err != nil || string(got) != "payload" {
		t.Fatalf("extracted file = %q, err=%v", got, err)
	}
}

func TestArchiveByteLimitReaderEnforcesBoundary(t *testing.T) {
	for _, tc := range []struct {
		name    string
		data    string
		limit   int64
		want    string
		wantErr bool
	}{
		{name: "below limit", data: "abc", limit: 4, want: "abc"},
		{name: "exact limit", data: "abcd", limit: 4, want: "abcd"},
		{name: "above limit", data: "abcde", limit: 4, want: "abcd", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := &archiveByteLimitReader{reader: strings.NewReader(tc.data), remaining: tc.limit}
			got, err := io.ReadAll(reader)
			if string(got) != tc.want {
				t.Fatalf("read = %q, want %q", got, tc.want)
			}
			if tc.wantErr != errors.Is(err, ErrArchiveLimitExceeded) {
				t.Fatalf("read error = %v, want limit error %v", err, tc.wantErr)
			}
		})
	}
}

func TestArchiveByteLimitReaderZeroLengthReadDoesNotConsumeInput(t *testing.T) {
	source := strings.NewReader("payload")
	reader := &archiveByteLimitReader{reader: source, remaining: 0}
	if n, err := reader.Read(nil); n != 0 || err != nil {
		t.Fatalf("zero-length read = (%d, %v), want (0, nil)", n, err)
	}
	if remaining, _ := io.ReadAll(source); string(remaining) != "payload" {
		t.Fatalf("zero-length read consumed source bytes")
	}
}

func TestExtractTarGzRejectsSymlinkedArchiveAncestor(t *testing.T) {
	base := t.TempDir()
	real := filepath.Join(base, "real")
	if err := os.Mkdir(real, 0o700); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(real, "payload.tar.gz")
	if err := WriteTarGz(archive, []ArchiveFile{{Name: "payload.txt", Path: writeTestArchiveSource(t, "payload")}}); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(real, alias); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	destination := filepath.Join(base, "destination")
	if err := ExtractTarGz(filepath.Join(alias, "payload.tar.gz"), destination); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("ExtractTarGz through symlinked archive ancestor error = %v, want ErrManifestInvalid", err)
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("destination was created after rejecting unsafe archive source: %v", err)
	}
}


func TestDigestFileRejectsSymlinkedAncestor(t *testing.T) {
	base := t.TempDir()
	real := filepath.Join(base, "real")
	if err := os.Mkdir(real, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(real, "payload"), []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(real, alias); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := DigestFile(filepath.Join(alias, "payload")); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("DigestFile through symlinked ancestor error = %v, want ErrManifestInvalid", err)
	}
}
