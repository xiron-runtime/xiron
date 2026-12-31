package store_test

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/xiron-runtime/xiron/application/provider/store"
)

func TestInstalledDirUsesPortableDigestSegment(t *testing.T) {
	root := filepath.Join(t.TempDir(), "providers")
	s, err := store.NewFileSystemStore(root)
	if err != nil {
		t.Fatal(err)
	}
	digest := "sha256:" + strings.Repeat("a", 64)
	got, err := s.InstalledDir("acme:processor", "1.2.3", digest)
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(root, "acme-processor", "1.2.3", strings.Repeat("a", 64))
	if got != want {
		t.Fatalf("InstalledDir = %q, want portable path %q", got, want)
	}
}

func TestInstalledDirRejectsMalformedDigest(t *testing.T) {
	s, err := store.NewFileSystemStore(filepath.Join(t.TempDir(), "providers"))
	if err != nil {
		t.Fatal(err)
	}
	for _, digest := range []string{"", "sha256:abc", "sha256:" + strings.Repeat("z", 64), "../escape"} {
		if _, err := s.InstalledDir("acme:processor", "1.2.3", digest); err == nil {
			t.Errorf("InstalledDir accepted malformed digest %q", digest)
		}
	}
}
