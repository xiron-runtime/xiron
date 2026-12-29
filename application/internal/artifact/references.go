package artifact

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/xiron-runtime/xiron/shared/runtimepin"
)

// ReferenceKind identifies a durable root keeping a content object reachable.
type ReferenceKind string

const (
	ReferenceGlobalInstall ReferenceKind = "global-install"
	ReferenceProjectLock   ReferenceKind = "project-lock"
	ReferenceBuildArtifact ReferenceKind = "build-artifact"
	ReferenceExecution     ReferenceKind = "execution"
	ReferenceWorker        ReferenceKind = "worker"
)

var (
	ErrReferenceConflict      = errors.New("artifact reference conflict")
	maxReferenceMetadataBytes = 1 << 20
)

type ObjectReference struct {
	Kind      ReferenceKind `json:"kind"`
	Owner     string        `json:"owner"`
	Digest    string        `json:"digest"`
	CreatedAt time.Time     `json:"created_at"`
}

type ReferencedObjectInfo struct {
	Object     ObjectInfo        `json:"object"`
	References []ObjectReference `json:"references,omitempty"`
}

// ReferenceInventory is a read-only reachability snapshot. Dangling references
// are retained explicitly so callers can diagnose missing CAS objects without
// confusing them with unreferenced objects or silently losing their owners.
type ReferenceInventory struct {
	Objects []ReferencedObjectInfo `json:"objects"`
	// UnreferencedObjects includes every object without a catalog root,
	// including corrupt and unsafe entries. It is diagnostic data, not a
	// deletion list.
	UnreferencedObjects []ObjectInfo `json:"unreferenced_objects,omitempty"`
	// VerifiedUnreferencedObjects is the strict subset whose content digest
	// matches its canonical CAS name. It is suitable for a future collector's
	// candidate evaluation, but is not by itself proof that no process is
	// using an object; platform-specific consumer pinning is still required.
	VerifiedUnreferencedObjects []ObjectInfo      `json:"verified_unreferenced_objects,omitempty"`
	DanglingReferences          []ObjectReference `json:"dangling_references,omitempty"`
}

// ReferenceCatalog stores reachability metadata separately from immutable blobs.
// Destructive GC is deliberately not exposed until process containment is proven
// on every supported platform.
type ReferenceCatalog struct{ root string }

func NewReferenceCatalog(root string) (*ReferenceCatalog, error) {
	if strings.TrimSpace(root) == "" {
		return nil, fmt.Errorf("reference catalog root is required")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	return &ReferenceCatalog{root: filepath.Clean(abs)}, nil
}

func (c *ReferenceCatalog) normalize(kind ReferenceKind, owner, digest string) (ObjectReference, string, error) {
	switch kind {
	case ReferenceGlobalInstall, ReferenceProjectLock, ReferenceBuildArtifact, ReferenceExecution, ReferenceWorker:
	default:
		return ObjectReference{}, "", fmt.Errorf("%w: unsupported reference kind %q", ErrManifestInvalid, kind)
	}
	owner = strings.TrimSpace(owner)
	if owner == "" || strings.ContainsRune(owner, 0) {
		return ObjectReference{}, "", fmt.Errorf("%w: reference owner is required", ErrManifestInvalid)
	}
	d, err := canonicalFileDigest(digest)
	if err != nil {
		return ObjectReference{}, "", err
	}
	ref := ObjectReference{Kind: kind, Owner: owner, Digest: "sha256:" + d}
	sum := sha256.Sum256([]byte(string(kind) + "\x00" + owner + "\x00" + ref.Digest))
	return ref, hex.EncodeToString(sum[:]), nil
}

func (c *ReferenceCatalog) lock(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ensureRealDirectoryPath(c.root); err != nil {
		return nil, err
	}
	l, err := runtimepin.Acquire(ctx, filepath.Join(c.root, ".catalog.lock"), runtimepin.Exclusive)
	if err != nil {
		return nil, err
	}
	return func() { _ = l.Close() }, nil
}

func (c *ReferenceCatalog) Register(ctx context.Context, kind ReferenceKind, owner, digest string) error {
	ref, key, err := c.normalize(kind, owner, digest)
	if err != nil {
		return err
	}
	unlock, err := c.lock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	root, err := c.openRoot()
	if err != nil {
		return err
	}
	defer root.Close()
	if existing, err := readObjectReferenceAt(root, key+".json"); err == nil {
		if existing.Kind == ref.Kind && existing.Owner == ref.Owner && existing.Digest == ref.Digest {
			return nil
		}
		return ErrReferenceConflict
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	ref.CreatedAt = time.Now().UTC()
	return writeObjectReferenceAt(root, key+".json", ref)
}

func (c *ReferenceCatalog) Remove(ctx context.Context, kind ReferenceKind, owner, digest string) error {
	want, key, err := c.normalize(kind, owner, digest)
	if err != nil {
		return err
	}
	unlock, err := c.lock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	root, err := c.openRoot()
	if err != nil {
		return err
	}
	defer root.Close()
	got, err := readObjectReferenceAt(root, key+".json")
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if got.Kind != want.Kind || got.Owner != want.Owner || got.Digest != want.Digest {
		return ErrReferenceConflict
	}
	if err = root.Remove(key + ".json"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncReferenceRoot(root)
}

func (c *ReferenceCatalog) openRoot() (*os.Root, error) {
	info, err := os.Lstat(c.root)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, fmt.Errorf("%w: reference root is not a real directory", ErrManifestInvalid)
	}
	root, err := os.OpenRoot(c.root)
	if err != nil {
		return nil, err
	}
	f, err := root.Open(".")
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	if !opened.IsDir() || !os.SameFile(info, opened) {
		_ = root.Close()
		return nil, fmt.Errorf("%w: reference root changed while opening", ErrManifestInvalid)
	}
	return root, nil
}

func writeObjectReferenceAt(root *os.Root, name string, ref ObjectReference) error {
	if root == nil || name == "" || filepath.Base(name) != name || name == "." || name == ".." {
		return fmt.Errorf("%w: invalid reference entry name %q", ErrManifestInvalid, name)
	}
	data, err := json.Marshal(ref)
	if err != nil {
		return err
	}
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return err
	}
	stage := ".reference-stage-" + hex.EncodeToString(nonce[:])
	f, err := root.OpenFile(stage, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = root.Remove(stage)
		}
	}()
	if _, err = f.Write(append(data, '\n')); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = root.Rename(stage, name); err != nil {
		return err
	}
	cleanup = false
	return syncReferenceRoot(root)
}

func syncReferenceRoot(root *os.Root) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := root.Open(".")
	if err != nil {
		return err
	}
	defer d.Close()
	if err = d.Sync(); err != nil && !errors.Is(err, os.ErrInvalid) {
		return err
	}
	return nil
}

func (c *ReferenceCatalog) List(ctx context.Context) ([]ObjectReference, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	unlock, err := c.lock(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	rootInfo, err := os.Lstat(c.root)
	if err != nil {
		return nil, err
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 || !rootInfo.IsDir() {
		return nil, fmt.Errorf("%w: reference root is not a real directory", ErrManifestInvalid)
	}
	root, err := c.openRoot()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	anchoredDir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer anchoredDir.Close()
	const referencePageSize = 256
	refs := make([]ObjectReference, 0)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entries, readErr := anchoredDir.ReadDir(referencePageSize)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return nil, readErr
		}
		for _, e := range entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
				continue
			}
			ref, err := readObjectReferenceAt(root, e.Name())
			if err != nil {
				return nil, err
			}
			_, key, err := c.normalize(ref.Kind, ref.Owner, ref.Digest)
			if err != nil {
				return nil, err
			}
			if e.Name() != key+".json" {
				return nil, ErrReferenceConflict
			}
			refs = append(refs, ref)
		}
		if errors.Is(readErr, io.EOF) || len(entries) == 0 {
			break
		}
	}
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].Digest != refs[j].Digest {
			return refs[i].Digest < refs[j].Digest
		}
		if refs[i].Kind != refs[j].Kind {
			return refs[i].Kind < refs[j].Kind
		}
		return refs[i].Owner < refs[j].Owner
	})
	return refs, nil
}

func readObjectReferenceAt(root *os.Root, name string) (ObjectReference, error) {
	var ref ObjectReference
	if root == nil || name == "" || filepath.Base(name) != name || name == "." || name == ".." {
		return ref, fmt.Errorf("%w: invalid reference entry name %q", ErrManifestInvalid, name)
	}
	info, err := root.Lstat(name)
	if err != nil {
		return ref, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return ref, fmt.Errorf("%w: reference is not a regular file", ErrManifestInvalid)
	}
	f, err := root.Open(name)
	if err != nil {
		return ref, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return ref, err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		return ref, fmt.Errorf("%w: reference changed while opening", ErrManifestInvalid)
	}
	if opened.Size() > int64(maxReferenceMetadataBytes) {
		return ref, fmt.Errorf("%w: reference metadata exceeds %d bytes", ErrManifestInvalid, maxReferenceMetadataBytes)
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(maxReferenceMetadataBytes)+1))
	if err != nil {
		return ref, err
	}
	if len(data) > maxReferenceMetadataBytes {
		return ref, fmt.Errorf("%w: reference metadata exceeds %d bytes", ErrManifestInvalid, maxReferenceMetadataBytes)
	}
	ref, err = decodeObjectReference(data)
	if err != nil {
		return ObjectReference{}, err
	}
	return ref, nil
}

func decodeObjectReference(data []byte) (ObjectReference, error) {
	var ref ObjectReference
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&ref); err != nil {
		return ref, fmt.Errorf("%w: invalid reference metadata: %v", ErrManifestInvalid, err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return ref, fmt.Errorf("%w: reference metadata contains multiple JSON values", ErrManifestInvalid)
		}
		return ref, fmt.Errorf("%w: invalid trailing reference metadata: %v", ErrManifestInvalid, err)
	}
	if ref.CreatedAt.IsZero() {
		return ref, fmt.Errorf("%w: reference creation time is required", ErrManifestInvalid)
	}
	return ref, nil
}

func readObjectReference(path string) (ObjectReference, error) {
	var ref ObjectReference
	info, err := os.Lstat(path)
	if err != nil {
		return ref, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return ref, fmt.Errorf("%w: reference is not a regular file", ErrManifestInvalid)
	}
	f, err := os.Open(path)
	if err != nil {
		return ref, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return ref, err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		return ref, fmt.Errorf("%w: reference changed while opening", ErrManifestInvalid)
	}
	if opened.Size() > int64(maxReferenceMetadataBytes) {
		return ref, fmt.Errorf("%w: reference metadata exceeds %d bytes", ErrManifestInvalid, maxReferenceMetadataBytes)
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(maxReferenceMetadataBytes)+1))
	if err != nil {
		return ref, err
	}
	if len(data) > maxReferenceMetadataBytes {
		return ref, fmt.Errorf("%w: reference metadata exceeds %d bytes", ErrManifestInvalid, maxReferenceMetadataBytes)
	}
	ref, err = decodeObjectReference(data)
	if err != nil {
		return ObjectReference{}, err
	}
	return ref, nil
}

// InventoryWithReferences combines verified CAS objects with durable references.
// It fails closed on malformed catalog metadata and never mutates either store.
func (s *FileCAS) InventoryWithReferences(ctx context.Context, c *ReferenceCatalog) (*ReferenceInventory, error) {
	if c == nil {
		return nil, fmt.Errorf("%w: reference catalog is required", ErrManifestInvalid)
	}
	objects, err := s.Inventory(ctx)
	if err != nil {
		return nil, err
	}
	refs, err := c.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("load artifact references: %w", err)
	}
	byDigest := make(map[string][]ObjectReference, len(refs))
	for _, r := range refs {
		byDigest[r.Digest] = append(byDigest[r.Digest], r)
	}
	inventory := &ReferenceInventory{Objects: make([]ReferencedObjectInfo, 0, len(objects))}
	for _, o := range objects {
		matched := byDigest[o.Digest]
		inventory.Objects = append(inventory.Objects, ReferencedObjectInfo{Object: o, References: matched})
		if len(matched) == 0 {
			inventory.UnreferencedObjects = append(inventory.UnreferencedObjects, o)
			if o.State == ObjectVerified {
				inventory.VerifiedUnreferencedObjects = append(inventory.VerifiedUnreferencedObjects, o)
			}
		}
		delete(byDigest, o.Digest)
	}
	for _, dangling := range byDigest {
		inventory.DanglingReferences = append(inventory.DanglingReferences, dangling...)
	}
	sort.Slice(inventory.DanglingReferences, func(i, j int) bool {
		a, b := inventory.DanglingReferences[i], inventory.DanglingReferences[j]
		if a.Digest != b.Digest {
			return a.Digest < b.Digest
		}
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		return a.Owner < b.Owner
	})
	return inventory, nil
}
