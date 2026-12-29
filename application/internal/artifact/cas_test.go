package artifact

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func TestDigestFileContextHonorsCancellation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "large.bin")
	if err := os.WriteFile(path, make([]byte, 256*1024), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := DigestFileContext(ctx, path); !errors.Is(err, context.Canceled) {
		t.Fatalf("DigestFileContext error = %v, want context.Canceled", err)
	}
}

type cancelAfterRead struct {
	cancel context.CancelFunc
	reads  int
}

func (r *cancelAfterRead) Read(p []byte) (int, error) {
	if r.reads > 0 {
		return 0, errors.New("reader should not be called after cancellation")
	}
	r.reads++
	r.cancel()
	return copy(p, []byte("first chunk")), nil
}

func TestCopyWithContextStopsBetweenChunks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	source := &cancelAfterRead{cancel: cancel}
	var destination bytes.Buffer
	_, err := copyWithContext(ctx, &destination, source)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("copyWithContext error = %v, want context.Canceled", err)
	}
	if got := destination.String(); got != "first chunk" {
		t.Fatalf("copied data = %q, want only the first chunk", got)
	}
	if source.reads != 1 {
		t.Fatalf("source reads = %d, want 1 after cancellation", source.reads)
	}
}

func TestFileCASEnsureFileDoesNotPublishAfterCancellation(t *testing.T) {
	cas, err := NewFileCAS(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(t.TempDir(), "payload")
	if err := os.WriteFile(source, []byte("cancelled payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := cas.EnsureFile(ctx, source, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("EnsureFile error = %v, want context.Canceled", err)
	}
	entries, err := os.ReadDir(filepath.Join(cas.Root(), "sha256"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("cancelled EnsureFile published %d objects", len(entries))
	}
}

func TestFileCASPublishesAndReusesVerifiedObjects(t *testing.T) {
	cas, err := NewFileCAS(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(t.TempDir(), "archive.tar.gz")
	if err := os.WriteFile(source, []byte("immutable archive payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	digest, err := DigestFile(source)
	if err != nil {
		t.Fatal(err)
	}

	first, reused, err := cas.EnsureFile(context.Background(), source, digest)
	if err != nil {
		t.Fatalf("first EnsureFile: %v", err)
	}
	if reused {
		t.Fatal("first publication unexpectedly reported reuse")
	}
	if _, err := os.Stat(first); err != nil {
		t.Fatalf("published object missing: %v", err)
	}
	second, reused, err := cas.EnsureFile(context.Background(), source, digest)
	if err != nil {
		t.Fatalf("second EnsureFile: %v", err)
	}
	if !reused || second != first {
		t.Fatalf("second EnsureFile = (%q, reused=%v), want same verified object", second, reused)
	}
	got, found, err := cas.Lookup(context.Background(), digest)
	if err != nil || !found || got != first {
		t.Fatalf("Lookup = (%q, %v, %v)", got, found, err)
	}
}

func TestFileCASRejectsAndQuarantinesCorruption(t *testing.T) {
	cas, err := NewFileCAS(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(t.TempDir(), "archive")
	if err := os.WriteFile(source, []byte("original"), 0o644); err != nil {
		t.Fatal(err)
	}
	digest, _ := DigestFile(source)
	object, _, err := cas.EnsureFile(context.Background(), source, digest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(object, []byte("tampered"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, found, err := cas.Lookup(context.Background(), digest); found || !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("Lookup corrupted object = (found=%v, err=%v), want checksum failure", found, err)
	}
	repaired, reused, err := cas.EnsureFile(context.Background(), source, digest)
	if err != nil {
		t.Fatalf("repair EnsureFile: %v", err)
	}
	if reused || repaired != object {
		t.Fatalf("repair = (%q, reused=%v), want republished object", repaired, reused)
	}
	if got, err := DigestFile(repaired); err != nil || got != digest {
		t.Fatalf("repaired digest = %q, err=%v", got, err)
	}
	entries, err := os.ReadDir(filepath.Join(cas.Root(), ".quarantine"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("quarantine entries = %d, err=%v; want one", len(entries), err)
	}
}

func TestFileCASConcurrentWritersConverge(t *testing.T) {
	cas, err := NewFileCAS(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(t.TempDir(), "archive")
	if err := os.WriteFile(source, make([]byte, 256*1024), 0o644); err != nil {
		t.Fatal(err)
	}
	digest, _ := DigestFile(source)
	const writers = 12
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	paths := make(chan string, writers)
	for n := 0; n < writers; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			path, _, err := cas.EnsureFile(context.Background(), source, digest)
			if err != nil {
				errs <- err
				return
			}
			paths <- path
		}()
	}
	wg.Wait()
	close(errs)
	close(paths)
	for err := range errs {
		t.Errorf("concurrent EnsureFile: %v", err)
	}
	var first string
	count := 0
	for path := range paths {
		count++
		if first == "" {
			first = path
		} else if path != first {
			t.Errorf("writer published divergent paths %q and %q", first, path)
		}
	}
	if count != writers {
		t.Fatalf("successful writers = %d, want %d", count, writers)
	}
	if got, err := DigestFile(first); err != nil || got != digest {
		t.Fatalf("converged object digest = %q, err=%v", got, err)
	}
}

func TestFileCASRejectsWrongDigestAndSymlinkSource(t *testing.T) {
	cas, err := NewFileCAS(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(t.TempDir(), "archive")
	if err := os.WriteFile(source, []byte("payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cas.EnsureFile(context.Background(), source, "sha256:"+strings.Repeat("0", 64)); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("wrong digest error = %v, want ErrChecksumMismatch", err)
	}
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(source, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, _, err := cas.EnsureFile(context.Background(), link, ""); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("symlink source error = %v, want ErrManifestInvalid", err)
	}
}

func TestDigestRegularFileContextRejectsReplacedPath(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "object")
	target := filepath.Join(t.TempDir(), "external")
	if err := os.WriteFile(path, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("external secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	observed, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := digestRegularFileContext(context.Background(), path, observed); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("digest replaced object error = %v, want ErrManifestInvalid", err)
	}
}

func TestFileCASRejectsSymlinkedAncestorAfterConstruction(t *testing.T) {
	root := t.TempDir()
	parent := filepath.Join(root, "store-parent")
	if err := os.Mkdir(parent, 0o700); err != nil {
		t.Fatal(err)
	}
	cas, err := NewFileCAS(filepath.Join(parent, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	external := filepath.Join(root, "external")
	if err := os.Mkdir(external, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(parent); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(external, parent); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	source := filepath.Join(root, "payload")
	if err := os.WriteFile(source, []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cas.EnsureFile(context.Background(), source, ""); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("EnsureFile through symlinked ancestor error = %v, want ErrManifestInvalid", err)
	}
	if _, err := os.Stat(filepath.Join(external, "cas")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("CAS created directory through symlinked ancestor: %v", err)
	}
}

func TestFileCASEnforcesSourceSizeLimitBeforePublication(t *testing.T) {
	cas, err := NewFileCAS(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(t.TempDir(), "oversized-archive")
	if err := os.WriteFile(source, []byte("0123456789"), 0o600); err != nil {
		t.Fatal(err)
	}
	digest, err := DigestFile(source)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := cas.EnsureFileWithLimit(context.Background(), source, digest, 9); err == nil || !strings.Contains(err.Error(), "exceeds 9 bytes") {
		t.Fatalf("EnsureFileWithLimit error = %v, want size-limit error", err)
	}
	entries, err := os.ReadDir(filepath.Join(cas.Root(), "sha256"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("size-rejected source published %d CAS objects", len(entries))
	}
}

func TestFileCASEnforceMaximumInt64SizeLimit(t *testing.T) {
	cas, err := NewFileCAS(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(t.TempDir(), "payload")
	payload := []byte("valid bounded payload")
	if err := os.WriteFile(source, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	path, reused, err := cas.EnsureFileWithLimit(context.Background(), source, "", int64(^uint64(0)>>1))
	if err != nil {
		t.Fatalf("EnsureFileWithLimit at MaxInt64: %v", err)
	}
	if reused {
		t.Fatal("first publication unexpectedly reported reuse")
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("published payload = %q, err=%v", got, err)
	}
}

func TestPublishCASObjectHonorsCancellationAtCommitBoundary(t *testing.T) {
	dir := t.TempDir()
	cas, err := NewFileCAS(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := cas.ensureLayout(); err != nil {
		t.Fatal(err)
	}
	root, err := cas.openStoreRoot()
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	stageName, err := newCASStageName()
	if err != nil {
		t.Fatal(err)
	}
	stage := filepath.ToSlash(filepath.Join("sha256", stageName))
	f, err := root.OpenFile(stage, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("verified payload")); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	object := filepath.ToSlash(filepath.Join("sha256", "published"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = publishCASObjectAt(ctx, root, stage, object, "sha256:test")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("publishCASObjectAt error = %v, want context.Canceled", err)
	}
	if _, err := root.Stat(stage); err != nil {
		t.Fatalf("cancelled staging file was unexpectedly removed: %v", err)
	}
	if _, err := root.Stat(object); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cancelled operation published object: stat error = %v", err)
	}
}

func TestFileCASOperationsStayAnchoredAfterRootReplacement(t *testing.T) {
	parent := t.TempDir()
	storePath := filepath.Join(parent, "cas")
	cas, err := NewFileCAS(storePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := cas.ensureLayout(); err != nil {
		t.Fatal(err)
	}
	root, err := cas.openStoreRoot()
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if runtime.GOOS == "windows" {
		// Windows does not permit renaming a directory while an os.Root handle
		// retains it. The rooted publication path is exercised by the other CAS
		// tests; this adversarial replacement scenario is Unix-specific.
		t.Skip("Windows prevents replacing a directory retained by os.Root")
	}
	if err := os.Rename(storePath, filepath.Join(parent, "cas-original")); err != nil {
		t.Fatal(err)
	}
	attacker := filepath.Join(parent, "attacker")
	if err := os.Mkdir(attacker, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(attacker, storePath); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	payload := []byte("anchored object publication")
	digest := DigestBytes(payload)
	hexDigest := strings.TrimPrefix(digest, "sha256:")
	stageName, err := newCASStageName()
	if err != nil {
		t.Fatal(err)
	}
	stageRelative := filepath.ToSlash(filepath.Join("sha256", stageName))
	f, err := root.OpenFile(stageRelative, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(payload); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	objectName := filepath.ToSlash(filepath.Join("sha256", hexDigest))
	if err := publishCASObjectAt(context.Background(), root, stageRelative, objectName, digest); err != nil {
		t.Fatal(err)
	}
	got, err := digestRootFileContext(context.Background(), root, objectName, nil)
	if err != nil || got != digest {
		t.Fatalf("retained-root object digest = %q, err=%v", got, err)
	}
	if _, err := os.Stat(filepath.Join(attacker, "sha256", hexDigest)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("publication escaped retained CAS root: %v", err)
	}
}
func TestDigestRootFileContextRejectsReplacedSymlink(t *testing.T) {
	parent := t.TempDir()
	store := filepath.Join(parent, "cas")
	cas, err := NewFileCAS(store)
	if err != nil {
		t.Fatal(err)
	}
	if err := cas.ensureLayout(); err != nil {
		t.Fatal(err)
	}
	root, err := cas.openStoreRoot()
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	name := filepath.ToSlash(filepath.Join("sha256", strings.Repeat("a", 64)))
	if err := root.WriteFile(name, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	observed, err := root.Lstat(name)
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(parent, "target")
	if err := os.WriteFile(target, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := root.Remove(name); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(store, name)); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := digestRootFileContext(context.Background(), root, name, observed); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("digest replaced rooted object error = %v, want ErrManifestInvalid", err)
	}
}


func TestFileCASRejectsSymlinkedSourceAncestor(t *testing.T) {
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
		t.Skipf("symlinks unavailable: %v", err)
	}
	cas, err := NewFileCAS(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := cas.EnsureFile(context.Background(), filepath.Join(alias, "payload"), ""); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("EnsureFile through symlinked source ancestor error = %v, want ErrManifestInvalid", err)
	}
	entries, err := os.ReadDir(filepath.Join(cas.Root(), "sha256"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("unsafe source published %d CAS objects", len(entries))
	}
}
