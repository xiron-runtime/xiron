package artifact

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestReferenceCatalogRegisterListRemove(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	catalog, err := NewReferenceCatalog(filepath.Join(root, "refs"))
	if err != nil {
		t.Fatal(err)
	}
	digest := "sha256:" + stringsOf('a', 64)
	if err := catalog.Register(ctx, ReferenceProjectLock, "/workspace/a", digest); err != nil {
		t.Fatal(err)
	}
	first, err := catalog.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 1 || first[0].Owner != "/workspace/a" || first[0].Digest != digest {
		t.Fatalf("unexpected references: %#v", first)
	}
	if err := catalog.Register(ctx, ReferenceProjectLock, "/workspace/a", digest); err != nil {
		t.Fatal(err)
	}
	second, err := catalog.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 1 || !second[0].CreatedAt.Equal(first[0].CreatedAt) {
		t.Fatalf("idempotent register changed reference: %#v", second)
	}
	if err := catalog.Remove(ctx, ReferenceProjectLock, "/workspace/a", digest); err != nil {
		t.Fatal(err)
	}
	if err := catalog.Remove(ctx, ReferenceProjectLock, "/workspace/a", digest); err != nil {
		t.Fatal(err)
	}
	remaining, err := catalog.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 {
		t.Fatalf("reference remains: %#v", remaining)
	}
}

func TestReferenceCatalogConcurrentRegistration(t *testing.T) {
	ctx := context.Background()
	catalog, err := NewReferenceCatalog(filepath.Join(t.TempDir(),¶»§q«^