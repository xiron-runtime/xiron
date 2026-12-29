package artifact

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWriteTarGzIsDeterministicAndExtractable(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src")
	if err := os.MkdirAll(src, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest := filepath.Join(src, "runtime.json")
	payload := filepath.Join(src, "tool")
	if err := os.WriteFile(manifest, []byte(`{"kind":"Executor"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(payload, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}

	// Deliberately unsorted input: the writer must order entries itself.
	files := []ArchiveFile{
		{Name: "tool", Path: payload},
		{Name: "runtime.json", Path: manifest},
	}
	first := filepath.Join(dir, "out", "first.tar.gz")
	second := filepath.Join(dir, "second.tar.gz")
	for _, dst := range []string{first, second} {
		if err := WriteTarGz(dst, files); err != nil {
			t.Fatalf("WriteTarGz(%s): %v", dst, err)
		}
	}
	one, err := os.ReadFile(first)
	if err != nil {
		t.Fatal(err)
	}
	two, err := os.ReadFile(second)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(one, two) {
		t.Fatal("identical inputs produced different archive bytes")
	}

	f, err := os.Open(first)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	var names []string
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if hdr.Typeflag != tar.TypeReg {
			t.Errorf("entry %q has type %d, want regular", hdr.Name, hdr.Typeflag)
		}
		if !hdr.ModTime.Equal(time.Unix(0, 0).UTC()) {
			t.Errorf("entry %q has non-fixed modtime %v", hdr.Name, hdr.ModTime)
		}
		names = append(names, hdr.Name)
		wantMode := int64(0o644)
		if hdr.Name == "tool" {
			wantMode = 0o755
		}
		if hdr.Mode != wantMode {
			t.Errorf("entry %q mode = %o, want %o", hdr.Name, hdr.Mode, wantMode)
		}
	}
	if len(names) != 2 || names[0] != "runtime.json" || names[1] != "tool" {
		t.Fatalf("archive entries = %v, want [runtime.json tool]", names)
	}

	out := filepath.Join(dir, "extracted")
	if err := ExtractTarGz(first, out); err != nil {
		t.Fatalf("ExtractTarGz: %v", err)
	}
	gotPayload, err := os.ReadFile(filepath.Join(out, "tool"))
	if err != nil || string(gotPayload) != "binary" {
		t.Fatalf("extracted payload = %q, err %v", gotPayload, err)
	}
	info, err := os.Stat(filepath.Join(out, "tool"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode()&0o111 == 0 {
		t.Error("extracted payload lost its executable bit")
	}
}

func TestWriteTarGzReplacesStaleArchiveAndDigestTracksNewBytes(t *testing.T) {
	dir := t.TempDir()
	oldPayload := filepath.Join(dir, "old.bin")
	newPayload := filepath.Join(dir, "new.bin")
	manifest := filepath.Join(dir, "runtime.json")
	if err := os.WriteFile(oldPayload, []byte("old-runtime"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(newPayload, []byte("new-runtime-with-different-content"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifest, []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	files := []ArchiveFile{
		{Name: "runtime.json", Path: manifest},
		{Name: "bin/runtime", Path: oldPayload},
	}

	dst := filepath.Join(dir, "catalog", "runtime.tar.gz")
	if err := WriteTarGz(dst, files); err != nil {
		t.Fatalf("first WriteTarGz: %v", err)
	}
	firstBytes, err := os.ReadFile(dst)
	if err != nil {
		t.Fatal(err)
	}
	firstDigest, err := DigestFile(dst)
	if err != nil {
		t.Fatal(err)
	}

	files[1].Path = newPayload
	if err := WriteTarGz(dst, files); err != nil {
		t.Fatalf("second WriteTarGz: %v", err)
	}
	secondBytes, err := os.ReadFile(dst)
	if err != nil {
		t.Fatal(err)
	}
	secondDigest, err := DigestFile(dst)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(firstBytes, secondBytes) {
		t.Fatal("second build left the stale archive bytes in place")
	}
	if firstDigest == secondDigest {
		t.Fatalf("archive digest did not track replacement bytes: %s", secondDigest)
	}

	extracted := filepath.Join(dir, "extracted")
	if err := ExtractTarGz(dst, extracted); err != nil {
		t.Fatalf("ExtractTarGz replacement: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(extracted, "bin", "runtime"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "new-runtime-with-different-content" {
		t.Fatalf("replacement payload = %q, want new runtime bytes", got)
	}
}

func TestWriteTarGzRejectsInvalidInputs(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.bin")
	if err := os.WriteFile(good, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(dir, "other.bin")
	if err := os.WriteFile(other, []byte("other"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.bin")
	if err := os.Symlink(good, link); err != nil {
		t.Fatal(err)
	}
	subdir := filepath.Join(dir, "subdir")
	if err := os.MkdirAll(subdir, 0o755); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name         string
		dst          string
		files        []ArchiveFile
		wantSentinel bool
	}{
		{name: "traversal", files: []ArchiveFile{{Name: "../escape", Path: good}}, wantSentinel: true},
		{name: "absolute", files: []ArchiveFile{{Name: "/abs", Path: good}}, wantSentinel: true},
		{name: "dot segment", files: []ArchiveFile{{Name: "a/./b", Path: good}}, wantSentinel: true},
		{name: "backslash", files: []ArchiveFile{{Name: `a\b`, Path: good}}, wantSentinel: true},
		{name: "empty name", files: []ArchiveFile{{Name: "", Path: good}}, wantSentinel: true},
		{name: "duplicate name", files: []ArchiveFile{{Name: "dup", Path: good}, {Name: "dup", Path: other}}, wantSentinel: true},
		{name: "missing source", files: []ArchiveFile{{Name: "missing", Path: filepath.Join(dir, "nope")}}},
		{name: "no source path", files: []ArchiveFile{{Name: "nosource"}}},
		{name: "symlink source", files: []ArchiveFile{{Name: "link", Path: link}}, wantSentinel: true},
		{name: "directory source", files: []ArchiveFile{{Name: "dir", Path: subdir}}, wantSentinel: true},
		{name: "empty archive", files: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := tc.dst
			if dst == "" {
				dst = filepath.Join(t.TempDir(), "nested", "out.tar.gz")
			}
			err := WriteTarGz(dst, tc.files)
			if err == nil {
				t.Fatal("WriteTarGz succeeded for invalid input")
			}
			if tc.wantSentinel && !errors.Is(err, ErrManifestInvalid) {
				t.Errorf("error = %v, want ErrManifestInvalid", err)
			}
			if _, statErr := os.Stat(dst); !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("partial archive left at %s: %v", dst, statErr)
			}
		})
	}

	if err := WriteTarGz("", []ArchiveFile{{Name: "x", Path: good}}); err == nil {
		t.Error("empty destination succeeded")
	}
}

func TestWriteTarGzRejectsSymlinkedDestinationAncestor(t *testing.T) {
	base := t.TempDir()
	real := filepath.Join(base, "real")
	if err := os.Mkdir(real, 0o700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(real, alias); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	source := filepath.Join(base, "source")
	if err := os.WriteFile(source, []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := WriteTarGz(filepath.Join(alias, "archive.tar.gz"), []ArchiveFile{{Name: "payload", Path: source}})
	if !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("error = %v, want ErrManifestInvalid", err)
	}
	if _, err := os.Lstat(filepath.Join(real, "archive.tar.gz")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("archive was published through symlink ancestor: %v", err)
	}
}

func TestWriteSHA256SUMSUsesRootedAtomicPublication(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "release.tar.gz")
	if err := os.WriteFile(archive, []byte("archive"), 0o600); err != nil {
		t.Fatal(err)
	}
	const digest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	if err := WriteSHA256SUMS(archive, digest); err != nil {
		t.Fatalf("WriteSHA256SUMS: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "SHA256SUMS"))
	if err != nil {
		t.Fatal(err)
	}
	want := digest + "  release.tar.gz\n"
	if string(got) != want {
		t.Fatalf("SHA256SUMS = %q, want %q", got, want)
	}
}

func TestWriteTarGzRejectsSymlinkedSourceAncestor(t *testing.T) {
	base := t.TempDir()
	real := filepath.Join(base, "real")
	if err := os.Mkdir(real, 0o700); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(real, "payload")
	if err := os.WriteFile(source, []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(real, alias); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	err := WriteTarGz(filepath.Join(base, "archive.tar.gz"), []ArchiveFile{{Name: "payload", Path: filepath.Join(alias, "payload")}})
	if !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("error = %v, want ErrManifestInvalid", err)
	}
	if _, err := os.Lstat(filepath.Join(base, "archive.tar.gz")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("archive published despite unsafe source: %v", err)
	}
}
