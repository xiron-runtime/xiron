package artifact

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/xiron-runtime/xiron/shared/runtimepin"
)

// FileCAS stores verified immutable file objects by their SHA-256 digest.
// Object names are independent of Module/Executor identity, allowing identical
// package archives to be reused by multiple installs in the same store.
type FileCAS struct {
	root string
}

// NewFileCAS creates a file-object store rooted at root.
func NewFileCAS(root string) (*FileCAS, error) {
	if strings.TrimSpace(root) == "" {
		return nil, fmt.Errorf("artifact CAS root is required")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("resolve artifact CAS root: %w", err)
	}
	return &FileCAS{root: filepath.Clean(abs)}, nil
}

// Root returns the absolute CAS root.
func (s *FileCAS) Root() string { return s.root }

// Lookup returns an object only after re-hashing it. Corrupt objects are
// quarantined and reported as checksum failures; they are never cache hits.
func (s *FileCAS) Lookup(ctx context.Context, digest string) (string, bool, error) {
	hexDigest, err := canonicalFileDigest(digest)
	if err != nil {
		return "", false, err
	}
	unlock, err := s.lock(ctx, hexDigest)
	if err != nil {
		return "", false, err
	}
	defer unlock()
	object := s.objectPath(hexDigest)
	info, err := os.Lstat(object)
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		if err := s.quarantine(object); err != nil {
			return "", false, fmt.Errorf("quarantine unsafe artifact object: %w", err)
		}
		return "", false, fmt.Errorf("%w: CAS object %s was not a regular file", ErrChecksumMismatch, digest)
	}
	actual, err := digestRegularFileContext(ctx, object, info)
	if err != nil {
		return "", false, fmt.Errorf("verify CAS object %s: %w", digest, err)
	}
	if actual != "sha256:"+hexDigest {
		if err := s.quarantine(object); err != nil {
			return "", false, fmt.Errorf("quarantine corrupt artifact object: %w", err)
		}
		return "", false, fmt.Errorf("%w: CAS object %s hashes to %s", ErrChecksumMismatch, digest, actual)
	}
	return object, true, nil
}

// EnsureFile verifies source against expectedDigest (when supplied), then
// atomically publishes it under its content digest. A verified existing object
// is returned without copying. Per-digest OS locks make concurrent writers
// converge on one complete object across processes.
func (s *FileCAS) EnsureFile(ctx context.Context, source, expectedDigest string) (string, bool, error) {
	return s.EnsureFileWithLimit(ctx, source, expectedDigest, 0)
}

// EnsureFileWithLimit is EnsureFile with an optional maximum source size.
// A zero limit preserves the unrestricted generic CAS behavior. The limit is
// enforced against the opened file and again while hashing and staging, so a
// concurrent in-place growth cannot bypass the ingestion ceiling.
func (s *FileCAS) EnsureFileWithLimit(ctx context.Context, source, expectedDigest string, maxBytes int64) (path string, reused bool, err error) {
	if maxBytes < 0 {
		return "", false, errors.New("CAS source size limit cannot be negative")
	}
	if ctx == nil {
		return "", false, errors.New("artifact CAS context is nil")
	}
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	sourceInfo, err := os.Lstat(source)
	if err != nil {
		return "", false, err
	}
	if sourceInfo.Mode()&os.ModeSymlink != 0 || !sourceInfo.Mode().IsRegular() {
		return "", false, fmt.Errorf("%w: CAS source %q is not a regular file", ErrManifestInvalid, source)
	}
	// Open once and retain this descriptor through hashing and staging. A path
	// replacement after this point cannot redirect the bytes being published.
	input, err := os.Open(source)
	if err != nil {
		return "", false, err
	}
	defer input.Close()
	openedInfo, err := input.Stat()
	if err != nil {
		return "", false, err
	}
	if !openedInfo.Mode().IsRegular() || !os.SameFile(sourceInfo, openedInfo) {
		return "", false, fmt.Errorf("%w: CAS source changed while opening", ErrManifestInvalid)
	}
	if maxBytes > 0 && openedInfo.Size() > maxBytes {
		return "", false, fmt.Errorf("CAS source exceeds %d bytes", maxBytes)
	}
	hash := sha256.New()
	var sourceBytes int64
	if maxBytes > 0 {
		sourceBytes, err = copyWithContext(ctx, hash, casSourceReaderWithLimit(input, maxBytes))
		if err == nil && sourceBytes > maxBytes {
			err = fmt.Errorf("CAS source exceeds %d bytes", maxBytes)
		}
	} else {
		sourceBytes, err = copyWithContext(ctx, hash, input)
	}
	if err != nil {
		return "", false, fmt.Errorf("hash CAS source: %w", err)
	}
	digest := "sha256:" + hex.EncodeToString(hash.Sum(nil))
	if strings.TrimSpace(expectedDigest) != "" {
		expected, err := canonicalFileDigest(expectedDigest)
		if err != nil {
			return "", false, err
		}
		if digest != "sha256:"+expected {
			return "", false, fmt.Errorf("%w: source hashes to %s, expected sha256:%s", ErrChecksumMismatch, digest, expected)
		}
	}
	hexDigest := strings.TrimPrefix(digest, "sha256:")
	unlock, err := s.lock(ctx, hexDigest)
	if err != nil {
		return "", false, err
	}
	defer unlock()
	object := s.objectPath(hexDigest)
	if info, statErr := os.Lstat(object); statErr == nil {
		if info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() {
			actual, hashErr := digestRegularFileContext(ctx, object, info)
			if hashErr == nil && actual == digest {
				return object, true, nil
			}
		}
		if err := s.quarantine(object); err != nil {
			return "", false, fmt.Errorf("quarantine invalid artifact object: %w", err)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return "", false, statErr
	}
	if _, err := input.Seek(0, 0); err != nil {
		return "", false, fmt.Errorf("rewind verified CAS source: %w", err)
	}
	stage, err := os.CreateTemp(filepath.Dir(object), ".stage-*")
	if err != nil {
		return "", false, err
	}
	stagePath := stage.Name()
	defer os.Remove(stagePath)
	mode := os.FileMode(0o644)
	if openedInfo.Mode().Perm()&0o111 != 0 {
		mode = 0o755
	}
	if err := stage.Chmod(mode); err != nil {
		_ = stage.Close()
		return "", false, err
	}
	var stagedBytes int64
	if maxBytes > 0 {
		stagedBytes, err = copyWithContext(ctx, stage, casSourceReaderWithLimit(input, maxBytes))
		if err == nil && stagedBytes > maxBytes {
			err = fmt.Errorf("CAS source exceeds %d bytes", maxBytes)
		}
	} else {
		stagedBytes, err = copyWithContext(ctx, stage, input)
	}
	copyErr := err
	if copyErr == nil && stagedBytes != sourceBytes {
		copyErr = fmt.Errorf("%w: CAS source length changed while staging", ErrChecksumMismatch)
	}
	if copyErr != nil {
		_ = stage.Close()
		return "", false, copyErr
	}
	if err := stage.Sync(); err != nil {
		_ = stage.Close()
		return "", false, err
	}
	if err := stage.Close(); err != nil {
		return "", false, err
	}
	stagedDigest, err := DigestFileContext(ctx, stagePath)
	if err != nil {
		return "", false, err
	}
	if stagedDigest != digest {
		return "", false, fmt.Errorf("%w: staged CAS object hashes to %s, source was %s", ErrChecksumMismatch, stagedDigest, digest)
	}
	if err := publishCASObject(ctx, stagePath, object, digest); err != nil {
		return "", false, err
	}
	return object, false, nil
}


// publishCASObject commits a fully verified staging file only while the
// operation remains active. Cancellation is checked at the final publication
// boundary so a cancelled ingestion cannot make a new object visible.
func publishCASObject(ctx context.Context, stagePath, object, digest string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(stagePath, object); err != nil {
		return fmt.Errorf("publish CAS object %s: %w", digest, err)
	}
	if err := syncDirectory(filepath.Dir(object)); err != nil {
		return fmt.Errorf("sync CAS object directory after publishing %s: %w", digest, err)
	}
	return nil
}

// casSourceReaderWithLimit adds a one-byte overflow probe without overflowing
// the int64 limit when callers request the largest representable file size.
func casSourceReaderWithLimit(source io.Reader, maxBytes int64) io.Reader {
	if maxBytes == int64(^uint64(0)>>1) {
		return source
	}
	return io.LimitReader(source, maxBytes+1)
}

func (s *FileCAS) objectPath(hexDigest string) string {
	return filepath.Join(s.root, "sha256", hexDigest)
}

func (s *FileCAS) ensureLayout() error {
	for _, path := range []string{s.root, filepath.Join(s.root, "sha256"), filepath.Join(s.root, ".locks"), filepath.Join(s.root, ".quarantine")} {
		if err := ensureRealDirectoryPath(path); err != nil {
			return fmt.Errorf("validate CAS directory %s: %w", path, err)
		}
	}
	return nil
}

// ensureRealDirectoryPath creates a directory tree without traversing symlinks.
// MkdirAll followed by Lstat of only the leaf is insufficient: an ancestor
// symlink would be followed before the leaf is inspected.
func ensureRealDirectoryPath(path string) error {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	absolute = filepath.Clean(absolute)
	volume := filepath.VolumeName(absolute)
	current := volume + string(os.PathSeparator)
	remaining := strings.TrimPrefix(absolute, current)
	for _, component := range strings.Split(remaining, string(os.PathSeparator)) {
		if component == "" || component == "." {
			continue
		}
		current = filepath.Join(current, component)
		if err := os.Mkdir(current, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
		info, err := os.Lstat(current)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return fmt.Errorf("%w: path component %s is not a real directory", ErrManifestInvalid, current)
		}
	}
	return nil
}

func (s *FileCAS) lock(ctx context.Context, hexDigest string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureLayout(); err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte("sha256:" + hexDigest))
	path := filepath.Join(s.root, ".locks", hex.EncodeToString(sum[:])+".lock")
	lock, err := runtimepin.Acquire(ctx, path, runtimepin.Exclusive)
	if err != nil {
		return nil, fmt.Errorf("lock artifact object %s: %w", hexDigest, err)
	}
	return func() { _ = lock.Close() }, nil
}

func (s *FileCAS) quarantine(object string) error {
	info, err := os.Lstat(object)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
		return fmt.Errorf("%w: refusing to quarantine a directory at an object path", ErrManifestInvalid)
	}
	placeholder, err := os.CreateTemp(filepath.Join(s.root, ".quarantine"), "corrupt-*")
	if err != nil {
		return err
	}
	target := placeholder.Name()
	if err := placeholder.Close(); err != nil {
		_ = os.Remove(target)
		return err
	}
	if err := os.Remove(target); err != nil {
		return err
	}
	if err := os.Rename(object, target); err != nil {
		return err
	}
	if err := syncDirectory(filepath.Dir(object)); err != nil {
		return fmt.Errorf("sync CAS object directory after quarantine: %w", err)
	}
	if err := syncDirectory(filepath.Dir(target)); err != nil {
		return fmt.Errorf("sync CAS quarantine directory: %w", err)
	}
	return nil
}

func canonicalFileDigest(digest string) (string, error) {
	value := strings.TrimSpace(digest)
	value = strings.TrimPrefix(value, "sha256:")
	if len(value) != sha256.Size*2 {
		return "", fmt.Errorf("%w: malformed file digest %q", ErrChecksumMismatch, digest)
	}
	decoded, err := hex.DecodeString(value)
	if err != nil || len(decoded) != sha256.Size {
		return "", fmt.Errorf("%w: malformed file digest %q", ErrChecksumMismatch, digest)
	}
	return strings.ToLower(value), nil
}
