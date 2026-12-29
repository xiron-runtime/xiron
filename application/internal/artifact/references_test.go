package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestReferenceCatalogRegisterListRemove(t *testing.T) {
	ctx := context.Background()
	c, err := NewReferenceCatalog(filepath.Join(t.TempDir(), "refs"))
	if err != nil {
		t.Fatal(err)
	}
	d := "sha256:" + stringsOf('a', 64)
	if err = c.Register(ctx, ReferenceProjectLock, "/repo/a", d); err != nil {
		t.Fatal(err)
	}
	first, err := c.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 1 || first[0].Owner != "/repo/a" {
		t.Fatalf("unexpected refs: %#v", first)
	}
	if err = c.Register(ctx, ReferenceProjectLock, "/repo/a", d); err != nil {
		t.Fatal(err)
	}
	second, err := c.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 1 || !second[0].CreatedAt.Equal(first[0].CreatedAt) {
		t.Fatal("idempotent register changed creation time")
	}
	if err = c.Remove(ctx, ReferenceProjectLock, "/repo/a", d); err != nil {
		t.Fatal(err)
	}
	if err = c.Remove(ctx, ReferenceProjectLock, "/repo/a", d); err != nil {
		t.Fatal(err)
	}
	left, err := c.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Fatalf("references remain: %#v", left)
	}
}

func TestReferenceCatalogConcurrentRegistration(t *testing.T) {
	c, err := NewReferenceCatalog(filepath.Join(t.TempDir(), "refs"))
	if err != nil {
		t.Fatal(err)
	}
	const n = 20
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- c.Register(context.Background(), ReferenceGlobalInstall, "module/demo@1", "sha256:"+stringsOf('b', 64))
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	refs, err := c.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 {
		t.Fatalf("got %d refs", len(refs))
	}
}

func TestReferenceCatalogRejectsSymlinkEntry(t *testing.T) {
	root := t.TempDir()
	c, err := NewReferenceCatalog(root)
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "ref.json")
	if err = os.WriteFile(target, []byte(`{"kind":"project-lock","owner":"x","digest":"sha256:`+stringsOf('c', 64)+`"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(target, filepath.Join(root, "attacker.json")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if _, err = c.List(context.Background()); err == nil {
		t.Fatal("expected symlink rejection")
	}
}

func TestInventoryWithReferences(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cas, err := NewFileCAS(filepath.Join(root, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(root, "payload")
	if err = os.WriteFile(src, []byte("payload"), 0600); err != nil {
		t.Fatal(err)
	}
	obj, _, err := cas.EnsureFile(ctx, src, "")
	if err != nil {
		t.Fatal(err)
	}
	digest, err := DigestFile(obj)
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewReferenceCatalog(filepath.Join(root, "refs"))
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Register(ctx, ReferenceProjectLock, "/repo/a", digest); err != nil {
		t.Fatal(err)
	}
	if err = c.Register(ctx, ReferenceGlobalInstall, "module/a@1", digest); err != nil {
		t.Fatal(err)
	}
	items, err := cas.InventoryWithReferences(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if len(items.Objects) != 1 || len(items.Objects[0].References) != 2 {
		t.Fatalf("unexpected inventory: %#v", items)
	}
	orphanSource := filepath.Join(root, "orphan")
	if err = os.WriteFile(orphanSource, []byte("unreferenced payload"), 0600); err != nil {
		t.Fatal(err)
	}
	orphanObject, _, err := cas.EnsureFile(ctx, orphanSource, "")
	if err != nil {
		t.Fatal(err)
	}
	orphanDigest, err := DigestFile(orphanObject)
	if err != nil {
		t.Fatal(err)
	}
	items, err = cas.InventoryWithReferences(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if len(items.UnreferencedObjects) != 1 || items.UnreferencedObjects[0].Digest != orphanDigest {
		t.Fatalf("unreferenced object not identified: %#v", items.UnreferencedObjects)
	}
	missing := "sha256:" + stringsOf('d', 64)
	if err = c.Register(ctx, ReferenceExecution, "execution/42", missing); err != nil {
		t.Fatal(err)
	}
	items, err = cas.InventoryWithReferences(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if len(items.DanglingReferences) != 1 || items.DanglingReferences[0].Digest != missing {
		t.Fatalf("dangling reference not reported: %#v", items.DanglingReferences)
	}
}

func TestReferenceCatalogRejectsMissingCreationTime(t *testing.T) {
	root := t.TempDir()
	c, err := NewReferenceCatalog(root)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "invalid.json")
	data := []byte(`{"kind":"project-lock","owner":"/repo","digest":"sha256:` + stringsOf('e', 64) + `"}`)
	if err = os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = c.List(context.Background()); err == nil {
		t.Fatal("expected missing creation time to be rejected")
	}
}

func stringsOf(ch byte, n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = ch
	}
	return string(b)
}

func TestInventoryWithReferencesSeparatesVerifiedCandidatesFromUnsafeEntries(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cas, err := NewFileCAS(filepath.Join(root, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := NewReferenceCatalog(filepath.Join(root, "refs"))
	if err != nil {
		t.Fatal(err)
	}

	source := filepath.Join(t.TempDir(), "verified.bin")
	if err := os.WriteFile(source, []byte("verified candidate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cas.EnsureFile(ctx, source, ""); err != nil {
		t.Fatal(err)
	}

	corrupt := filepath.Join(cas.Root(), "sha256", stringsOf('c', 64))
	if err := os.WriteFile(corrupt, []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	unsafe := filepath.Join(cas.Root(), "sha256", "not-a-digest")
	if err := os.WriteFile(unsafe, []byte("unsafe"), 0o600); err != nil {
		t.Fatal(err)
	}

	inventory, err := cas.InventoryWithReferences(ctx, catalog)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(inventory.UnreferencedObjects); got != 3 {
		t.Fatalf("unreferenced objects = %d, want all 3 diagnostic entries", got)
	}
	if got := len(inventory.VerifiedUnreferencedObjects); got != 1 {
		t.Fatalf("verified unreferenced objects = %d, want only the digest-verified object", got)
	}
	if inventory.VerifiedUnreferencedObjects[0].State != ObjectVerified {
		t.Fatalf("verified candidate state = %q", inventory.VerifiedUnreferencedObjects[0].State)
	}
	for _, candidate := range inventory.VerifiedUnreferencedObjects {
		if candidate.Path == corrupt || candidate.Path == unsafe {
			t.Fatalf("unsafe diagnostic entry leaked into verified candidates: %#v", candidate)
		}
	}
	if _, err := os.Stat(corrupt); err != nil {
		t.Fatalf("inventory must remain read-only for corrupt objects: %v", err)
	}
	if _, err := os.Stat(unsafe); err != nil {
		t.Fatalf("inventory must remain read-only for unsafe objects: %v", err)
	}
}

func TestReadObjectReferenceRejectsReplacedPath(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "reference.json")
	target := filepath.Join(t.TempDir(), "outside.json")
	data := []byte(`{"kind":"project-lock","owner":"x","digest":"sha256:` + stringsOf('f', 64) + `","created_at":"2026-01-01T00:00:00Z"}`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := readObjectReference(path); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("read replaced reference error = %v, want ErrManifestInvalid", err)
	}
}

func TestEnsureRealDirectoryPathAnchorsEveryComponent(t *testing.T) {
	parent := t.TempDir()
	external := filepath.Join(parent, "external")
	if err := os.Mkdir(external, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(parent, "linked")
	if err := os.Symlink(external, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := ensureRealDirectoryPath(filepath.Join(link, "nested", "catalog")); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("ensure through symlink error = %v, want ErrManifestInvalid", err)
	}
	if _, err := os.Stat(filepath.Join(external, "nested")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("directory was created through symlink: %v", err)
	}
}

func TestReferenceCatalogRejectsSymlinkedAncestor(t *testing.T) {
	parent := t.TempDir()
	external := filepath.Join(parent, "external")
	if err := os.Mkdir(external, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(parent, "linked-parent")
	if err := os.Symlink(external, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	catalog, err := NewReferenceCatalog(filepath.Join(link, "catalog"))
	if err != nil {
		t.Fatal(err)
	}
	err = catalog.Register(context.Background(), ReferenceProjectLock, "project", "sha256:"+stringsOf('a', 64))
	if !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("Register through symlinked ancestor error = %v, want ErrManifestInvalid", err)
	}
	if _, err := os.Stat(filepath.Join(external, "catalog")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("catalog created through symlinked ancestor: %v", err)
	}
}

func TestReferenceCatalogRejectsUnknownAndTrailingJSON(t *testing.T) {
	for name, data := range map[string]string{
		"unknown-field":   `{"kind":"project-lock","owner":"x","digest":"sha256:` + stringsOf('a', 64) + `","created_at":"2026-01-01T00:00:00Z","unexpected":true}`,
		"multiple-values": `{"kind":"project-lock","owner":"x","digest":"sha256:` + stringsOf('a', 64) + `","created_at":"2026-01-01T00:00:00Z"} {}`,
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			catalog, err := NewReferenceCatalog(root)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, "entry.json"), []byte(data), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := catalog.List(context.Background()); !errors.Is(err, ErrManifestInvalid) {
				t.Fatalf("List error = %v, want ErrManifestInvalid", err)
			}
		})
	}
}

func TestReadObjectReferenceRejectsOversizedMetadata(t *testing.T) {
	path := filepath.Join(t.TempDir(), "oversized.json")
	data := make([]byte, maxReferenceMetadataBytes+1)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readObjectReference(path); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("oversized reference error = %v, want ErrManifestInvalid", err)
	}
}

func TestReferenceCatalogListReadsLargeCatalogInPages(t *testing.T) {
	root := t.TempDir()
	catalog, err := NewReferenceCatalog(root)
	if err != nil {
		t.Fatal(err)
	}
	const count = 600
	for i := 0; i < count; i++ {
		owner := fmt.Sprintf("module/%04d", i)
		ref, key, err := catalog.normalize(ReferenceGlobalInstall, owner, "sha256:"+stringsOf('a', 64))
		if err != nil {
			t.Fatal(err)
		}
		ref.CreatedAt = time.Date(2026, 1, 1, 0, 0, i, 0, time.UTC)
		data, err := json.Marshal(ref)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, key+".json"), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	refs, err := catalog.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != count {
		t.Fatalf("catalog entries = %d, want %d", len(refs), count)
	}
	for i := 1; i < len(refs); i++ {
		if refs[i-1].Owner > refs[i].Owner {
			t.Fatalf("catalog order is not deterministic at %d: %q before %q", i, refs[i-1].Owner, refs[i].Owner)
		}
	}
}

func TestReadObjectReferenceAtUsesRetainedRoot(t *testing.T) {
	parent := t.TempDir()
	rootPath := filepath.Join(parent, "catalog")
	if err := os.Mkdir(rootPath, 0o700); err != nil {
		t.Fatal(err)
	}
	original := ObjectReference{
		Kind: ReferenceProjectLock, Owner: "project-a",
		Digest: "sha256:" + strings.Repeat("a", 64), CreatedAt: time.Now().UTC(),
	}
	data, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rootPath, "entry.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(rootPath)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	moved := filepath.Join(parent, "catalog-original")
	if err := os.Rename(rootPath, moved); err != nil {
		t.Fatal(err)
	}
	attacker := filepath.Join(parent, "attacker")
	if err := os.Mkdir(attacker, 0o700); err != nil {
		t.Fatal(err)
	}
	hostile := ObjectReference{
		Kind: ReferenceProjectLock, Owner: "attacker",
		Digest: "sha256:" + strings.Repeat("b", 64), CreatedAt: time.Now().UTC(),
	}
	hostileData, err := json.Marshal(hostile)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(attacker, "entry.json"), hostileData, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(attacker, rootPath); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}

	got, err := readObjectReferenceAt(root, "entry.json")
	if err != nil {
		t.Fatal(err)
	}
	if got.Owner != original.Owner || got.Digest != original.Digest {
		t.Fatalf("read reference = %+v, want retained-root reference %+v", got, original)
	}
}

func TestReferenceRootMutationsStayAnchoredAfterPathReplacement(t *testing.T) {
	parent := t.TempDir()
	path := filepath.Join(parent, "catalog")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := os.Rename(path, filepath.Join(parent, "catalog-original")); err != nil {
		t.Fatal(err)
	}
	attacker := filepath.Join(parent, "attacker")
	if err := os.Mkdir(attacker, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(attacker, path); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	ref := ObjectReference{
		Kind: ReferenceProjectLock, Owner: "retained",
		Digest: "sha256:" + strings.Repeat("a", 64), CreatedAt: time.Now().UTC(),
	}
	if err := writeObjectReferenceAt(root, "retained.json", ref); err != nil {
		t.Fatal(err)
	}
	got, err := readObjectReferenceAt(root, "retained.json")
	if err != nil {
		t.Fatal(err)
	}
	if got.Owner != ref.Owner {
		t.Fatalf("retained root write produced %+v", got)
	}
	if _, err := os.Stat(filepath.Join(attacker, "retained.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("mutation escaped retained root: %v", err)
	}
	if err := root.Remove("retained.json"); err != nil {
		t.Fatal(err)
	}
	if _, err := readObjectReferenceAt(root, "retained.json"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retained root removal failed: %v", err)
	}
}
