package artifact

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// ObjectState describes the result of a read-only CAS inventory check.
type ObjectState string

const (
	ObjectVerified ObjectState = "verified"
	ObjectCorrupt  ObjectState = "corrupt"
	ObjectUnsafe   ObjectState = "unsafe"
)

// ObjectInfo is a point-in-time description of one entry in the file CAS.
// Inventory never quarantines or removes entries; callers can inspect damage
// before deciding whether a repair operation is appropriate.
type ObjectInfo struct {
	Digest string      `json:"digest"`
	Path   string      `json:"path"`
	Size   int64       `json:"size_bytes"`
	State  ObjectState `json:"state"`
	Reason string      `json:"reason,omitempty"`
}

// Inventory enumerates the CAS object namespace and verifies every object
// without mutating it. Temporary publication files and lock/quarantine data
// are deliberately excluded. Entries outside the canonical one-file-per-digest
// layout are reported as unsafe instead of being silently ignored.
func (s *FileCAS) Inventory(ctx context.Context) ([]ObjectInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	storeInfo, err := os.Lstat(s.root)
	if errors.Is(err, os.ErrNotExist) {
		return []ObjectInfo{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("inspect CAS root: %w", err)
	}
	if storeInfo.Mode()&os.ModeSymlink != 0 || !storeInfo.IsDir() {
		return nil, fmt.Errorf("%w: CAS root is not a real directory", ErrManifestInvalid)
	}
	store, err := os.OpenRoot(s.root)
	if err != nil {
		return nil, fmt.Errorf("open CAS root: %w", err)
	}
	defer store.Close()
	storeDir, err := store.Open(".")
	if err != nil {
		return nil, err
	}
	openedStoreInfo, err := storeDir.Stat()
	_ = storeDir.Close()
	if err != nil {
		return nil, err
	}
	if !openedStoreInfo.IsDir() || !os.SameFile(storeInfo, openedStoreInfo) {
		return nil, fmt.Errorf("%w: CAS root changed while opening", ErrManifestInvalid)
	}
	namespaceInfo, err := store.Lstat("sha256")
	if errors.Is(err, os.ErrNotExist) {
		return []ObjectInfo{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("inspect CAS object namespace: %w", err)
	}
	if namespaceInfo.Mode()&os.ModeSymlink != 0 || !namespaceInfo.IsDir() {
		return nil, fmt.Errorf("%w: CAS object namespace is not a real directory", ErrManifestInvalid)
	}
	namespaceRoot, err := store.OpenRoot("sha256")
	if err != nil {
		return nil, fmt.Errorf("open CAS object namespace: %w", err)
	}
	defer namespaceRoot.Close()
	namespaceDir, err := namespaceRoot.Open(".")
	if err != nil {
		return nil, err
	}
	openedNamespaceInfo, err := namespaceDir.Stat()
	if err != nil {
		_ = namespaceDir.Close()
		return nil, err
	}
	if !openedNamespaceInfo.IsDir() || !os.SameFile(namespaceInfo, openedNamespaceInfo) {
		_ = namespaceDir.Close()
		return nil, fmt.Errorf("%w: CAS object namespace changed while opening", ErrManifestInvalid)
	}

	const inventoryPageSize = 256
	result := make([]ObjectInfo, 0)
	for {
		if err := ctx.Err(); err != nil {
			_ = namespaceDir.Close()
			return nil, err
		}
		entries, readErr := namespaceDir.ReadDir(inventoryPageSize)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			_ = namespaceDir.Close()
			return nil, fmt.Errorf("read CAS object namespace: %w", readErr)
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				_ = namespaceDir.Close()
				return nil, err
			}
			name := entry.Name()
			if strings.HasPrefix(name, ".stage-") {
				continue
			}
			path := filepath.Join(s.root, "sha256", name)
			info := ObjectInfo{Path: path, State: ObjectUnsafe}
			if len(name) == 64 {
				if _, digestErr := canonicalFileDigest(name); digestErr == nil {
					info.Digest = "sha256:" + strings.ToLower(name)
				}
			}
			if info.Digest == "" {
				info.Reason = "entry name is not a canonical SHA-256 digest"
			} else {
				fileInfo, statErr := namespaceRoot.Lstat(name)
				if statErr != nil {
					info.Reason = statErr.Error()
				} else if fileInfo.Mode()&os.ModeSymlink != 0 || !fileInfo.Mode().IsRegular() {
					info.Reason = "object is not a regular file"
				} else {
					info.Size = fileInfo.Size()
					actual, hashErr := digestRootFileContext(ctx, namespaceRoot, name, fileInfo)
					if hashErr != nil {
						info.Reason = hashErr.Error()
					} else if actual != info.Digest {
						info.State = ObjectCorrupt
						info.Reason = "content digest does not match object name"
					} else {
						info.State = ObjectVerified
					}
				}
			}
			result = append(result, info)
		}
		if errors.Is(readErr, io.EOF) || len(entries) == 0 {
			break
		}
	}
	if err := namespaceDir.Close(); err != nil {
		return nil, err
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Path < result[j].Path })
	return result, nil
}

// digestRegularFileContext hashes the enumerated object without following a
// path that was replaced by a symlink between ReadDir and Open.
func digestRegularFileContext(ctx context.Context, path string, enumerated os.FileInfo) (string, error) {
	current, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if current.Mode()&os.ModeSymlink != 0 || !current.Mode().IsRegular() || !os.SameFile(enumerated, current) {
		return "", fmt.Errorf("%w: CAS object changed or is not a regular file", ErrManifestInvalid)
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(current, opened) {
		return "", fmt.Errorf("%w: CAS object changed while opening", ErrManifestInvalid)
	}
	h := sha256.New()
	if _, err := copyWithContext(ctx, h, f); err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", h.Sum(nil)), nil
}
