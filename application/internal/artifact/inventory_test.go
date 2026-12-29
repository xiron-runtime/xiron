package artifact

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestFileCASInventoryReportsVerifiedCorruptAndUnsafeEntries(t *testing.T) {
	root := t.TempDir()
	cas, err := NewFileCAS(root)
	if err != nil {
		t.Fatal(err)
	}
	validSource := filepath.Join(t.TempDir(), "valid")
	if err := os.WriteFile(validSource, []byte("valid object"), 0o600); err != nil {
		t.Fatal(err)
	}
	validDigest, err := DigestFile(validSource)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := cas.EnsureFile(context.Background(), validSource, validDigest); err != nil {
		t.Fatal(err)
	}
	corruptPath := filepath.Join(root, "sha256", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err := os.WriteFile(corruptPath, []byte("not the named digest"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "sha256", "not-a-digest"), []byte("unknown"), 0o600); err != nil {
		t.Fatal(err)
	}

	objects, err := cas.Inventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	states := map[ObjectState]int{}
	for _, object := range objects {
		states[object.State]++
	}
	if states[ObjectVerified] != 1 || states[ObjectCorrupt] != 1 || states[ObjectUnsafe] != 1 {
		t.Fatalf("inventory states = %#v; want one verified, corrupt, and unsafe object", states)
	}
	if _, err := os.Stat(corruptPath); err != nil {
		t.Fatalf("inventory must be read-only; corrupt object was changed: %v", err)
	}
}

func TestFileCASInventoryHonorsCancellation(t *testing.T) {
	cas, err := NewFileCAS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := cas.Inventory(ctx); err == nil {
		t.Fatal("Inventory with canceled context unexpectedly succeeded")
	}
}

func TestFileCASInventoryRejectsSymlinkObjectNamespace(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "unrelated"), []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "sha256")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	cas, err := NewFileCAS(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cas.Inventory(context.Background()); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("Inventory through symlink namespace error = %v, want ErrManifestInvalid", err)
	}
}

func TestFileCASInventoryRejectsSymlinkStoreRoot(t *testing.T) {
	outside := t.TempDir()
	if err := os.Mkdir(filepath.Join(outside, "sha256"), 0o700); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "cas-link")
	if err := os.Symlink(outside, root); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	cas, err := NewFileCAS(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cas.Inventory(context.Background()); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("Inventory through symlink store root error = %v, want ErrManifestInvalid", err)
	}
}

func TestFileCASInventoryReadsLargeNamespacesInBoundedPages(t *testing.T) {
	root := t.TempDir()
	cas, err := NewFileCAS(root)
	if err != nil {
		t.Fatal(err)
	}
	const count = 600
	namespace := filepath.Join(root, "sha256")
	if err := os.MkdirAll(namespace, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < count; i++ {
		name := fmt.Sprintf("unsafe-%04d", i)
		if err := os.WriteFile(filepath.Join(namespace, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	objects, err := cas.Inventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(objects) != count {
		t.Fatalf("inventory entries = %d, want %d", len(objects), count)
	}
	for i := 1; i < len(objects); i++ {
		if objects[i-1].Path > objects[i].Path {
			t.Fatalf("inventory is not sorted at %d: %q before %q", i, objects[i-1].Path, objects[i].Path)
		}
	}
}


func TestFileCASInventoryRejectsSymlinkedRootAncestor(t *testing.T) {
	base := t.TempDir()
	realParent := filepath.Join(base, "real-parent")
	if err := os.Mkdir(realParent, 0o700); err != nil {
		t.Fatal(err)
	}
	casRoot := filepath.Join(realParent, "cas")
	if err := os.Mkdir(casRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(casRoot, "sha256"), 0o700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(realParent, alias); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	cas, err := NewFileCAS(filepath.Join(alias, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cas.Inventory(context.Background()); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("Inventory through symlinked ancestor error = %v, want ErrManifestInvalid", err)
	}
}
