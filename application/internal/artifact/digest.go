package artifact

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// ErrChecksumMismatch identifies a digest that is missing, malformed, or does
// not match the artifact at hand. It lets callers distinguish a verification
// failure (retrying is pointless) from an I/O failure (retrying may help).
var ErrChecksumMismatch = errors.New("artifact checksum mismatch")

// DigestFile returns the sha256:... digest of a file.
func DigestFile(path string) (string, error) {
	return DigestFileContext(context.Background(), path)
}

// DigestFileContext hashes a file while observing cancellation between reads.
// DigestFile remains the compatibility API for callers without a context.
func DigestFileContext(ctx context.Context, path string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// Resolve every path component without following symlinks, then retain
	// the opened descriptor for the complete digest operation.
	f, _, err := openRegularSource(path)
	if err != nil {
		return "", fmt.Errorf("open artifact for digest: %w", err)
	}
	defer f.Close()

	h := sha256.New()
	if _, err := copyWithContext(ctx, h, f); err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%s", hex.EncodeToString(h.Sum(nil))), nil
}

// copyWithContext checks cancellation between each source read.
func copyWithContext(ctx context.Context, dst io.Writer, src io.Reader) (int64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return io.CopyBuffer(dst, contextReader{ctx: ctx, r: src}, make([]byte, 128*1024))
}

// DigestBytes returns the sha256:... digest of data.
func DigestBytes(data []byte) string {
	h := sha256.New()
	_, _ = h.Write(data)
	return fmt.Sprintf("sha256:%s", hex.EncodeToString(h.Sum(nil)))
}

// DigestTree returns a deterministic sha256:... digest of a directory tree.
//
// Every regular file contributes its slash-separated path relative to root
// and its contents, in sorted path order, each length-prefixed so that no two
// distinct trees can hash to the same value. This makes the digest sensitive
// to the layout as well as the bytes, so two trees that merely concatenate to
// the same byte stream are still distinguished, and a directory and an
// archive that expand to the same tree produce the same digest.
//
// The existing digest format intentionally remains path-and-content based:
// executable mode and empty directories do not contribute. Symbolic links and
// special files are rejected rather than followed or silently omitted.
func DigestTree(rootPath string) (string, error) {
	return DigestTreeContext(context.Background(), rootPath)
}

// DigestTreeContext computes a canonical tree digest while observing ctx.
func DigestTreeContext(ctx context.Context, rootPath string) (string, error) {
	return DigestTreeExcludingContext(ctx, rootPath)
}

// DigestTreeExcluding computes the canonical tree digest while omitting only
// exact, normalized slash-separated relative paths. It is intended for store
// metadata that records the digest of the payload and must not hash itself.
func DigestTreeExcluding(rootPath string, excluded ...string) (string, error) {
	return DigestTreeExcludingContext(context.Background(), rootPath, excluded...)
}

// DigestTreeExcludingContext computes the canonical tree digest and stops
// enumeration or hashing when ctx is cancelled.
func DigestTreeExcludingContext(ctx context.Context, rootPath string, excluded ...string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	exclusions := make(map[string]struct{}, len(excluded))
	for _, name := range excluded {
		if name == "" || filepath.IsAbs(name) {
			return "", invalidTreePath(name, "excluded tree path must be relative")
		}
		clean := filepath.ToSlash(filepath.Clean(filepath.FromSlash(name)))
		if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || clean != name {
			return "", invalidTreePath(name, "excluded tree path is not normalized")
		}
		if _, exists := exclusions[clean]; exists {
			return "", invalidTreePath(name, "duplicate excluded tree path")
		}
		exclusions[clean] = struct{}{}
	}
	root, err := openTreeRoot(rootPath)
	if err != nil {
		return "", err
	}
	defer root.Close()

	var files []treeFile
	if err := collectTreeFiles(ctx, root, ".", &files); err != nil {
		return "", err
	}
	if len(exclusions) > 0 {
		filtered := files[:0]
		for _, entry := range files {
			if _, skip := exclusions[entry.path]; !skip {
				filtered = append(filtered, entry)
			}
		}
		files = filtered
	}
	sort.Slice(files, func(i, j int) bool {
		return files[i].path < files[j].path
	})

	h := sha256.New()
	var length [8]byte
	for _, entry := range files {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		binary.BigEndian.PutUint64(length[:], uint64(len(entry.path)))
		_, _ = h.Write(length[:])
		_, _ = h.Write([]byte(entry.path))

		f, observed, err := openTreeFile(root, filepath.FromSlash(entry.path))
		if err != nil {
			return "", err
		}
		if !os.SameFile(entry.info, observed) {
			_ = f.Close()
			return "", invalidTreePath(entry.path, "tree file changed during digest calculation")
		}

		counter := &countingWriter{w: h}
		_, copyErr := copyWithContext(ctx, counter, f)
		closeErr := f.Close()
		if copyErr != nil {
			return "", copyErr
		}
		if closeErr != nil {
			return "", closeErr
		}

		binary.BigEndian.PutUint64(length[:], uint64(counter.n))
		_, _ = h.Write(length[:])
	}
	return fmt.Sprintf("sha256:%s", hex.EncodeToString(h.Sum(nil))), nil
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// VerifySHA256 checks that the file at path has the expected SHA-256 digest.
// The expected digest may be bare hex or carry the "sha256:" prefix used by
// install records. An empty expected digest is an error: verification must
// never be silently skipped.
func VerifySHA256(path, expected string) error {
	return VerifySHA256Context(context.Background(), path, expected)
}

// VerifySHA256Context verifies a file digest and stops hashing when ctx is
// cancelled. The expected digest may be bare hex or sha256:-prefixed.
func VerifySHA256Context(ctx context.Context, path, expected string) error {
	if strings.TrimSpace(expected) == "" {
		return fmt.Errorf("%w: expected sha256 missing for %s", ErrChecksumMismatch, path)
	}
	want := strings.TrimPrefix(strings.TrimSpace(expected), "sha256:")
	if len(want) != sha256.Size*2 {
		return fmt.Errorf("%w: malformed expected sha256 %q", ErrChecksumMismatch, expected)
	}
	if _, err := hex.DecodeString(want); err != nil {
		return fmt.Errorf("%w: malformed expected sha256 %q", ErrChecksumMismatch, expected)
	}
	got, err := DigestFileContext(ctx, path)
	if err != nil {
		return fmt.Errorf("hash artifact: %w", err)
	}
	got = strings.TrimPrefix(got, "sha256:")
	if !strings.EqualFold(got, want) {
		return fmt.Errorf("%w: %s: got %s want %s", ErrChecksumMismatch, path, got, want)
	}
	return nil
}
