package artifact

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

var (
	// ErrManifestInvalid is returned when an artifact manifest is invalid.
	ErrManifestInvalid = errors.New("invalid artifact manifest")
	// ErrArchiveLimitExceeded identifies an archive that exceeds a host-configured resource ceiling.
	ErrArchiveLimitExceeded = errors.New("archive resource limit exceeded")
)

// ArchiveLimits bounds hostile archive metadata and expanded payloads. A zero
// field disables that individual ceiling; negative values are rejected. Hosts
// should derive values from their approved resource policy rather than relying
// on package-controlled metadata.
type ArchiveLimits struct {
	MaxEntries      int
	MaxArchiveBytes int64
	MaxTotalBytes   int64
	MaxFileBytes    int64
	MaxPathBytes    int
	MaxPathDepth    int
}

func (l ArchiveLimits) validate() error {
	if l.MaxEntries < 0 || l.MaxArchiveBytes < 0 || l.MaxTotalBytes < 0 || l.MaxFileBytes < 0 || l.MaxPathBytes < 0 || l.MaxPathDepth < 0 {
		return fmt.Errorf("%w: archive limits cannot be negative", ErrArchiveLimitExceeded)
	}
	return nil
}

// IsArchive reports whether path is a gzip-compressed tarball.
func IsArchive(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()

	// gzip magic: 1f 8b
	head := make([]byte, 2)
	if _, err := io.ReadFull(f, head); err != nil {
		return false
	}
	return head[0] == 0x1f && head[1] == 0x8b
}

// ExtractTarGz extracts a .tar.gz archive into dst.
// If every entry shares a single common top-level directory
// (that directory is a prefix for all entries), that directory
// is stripped so the payload lands directly in dst.
// Otherwise the original paths are preserved (flat archives).
// Only regular files and directories are accepted. Symlinks, hardlinks, device
// entries, names that are not strictly relative and contained in dst, and
// writes through pre-existing symlinks are rejected with an error wrapping
// ErrManifestInvalid. Operations on entry paths are confined to dst by os.Root,
// so a hostile name cannot escape even if the destination tree changes during
// extraction.
func ExtractTarGz(archivePath, dst string) error {
	return ExtractTarGzWithLimits(archivePath, dst, ArchiveLimits{})
}

// ExtractTarGzWithLimits extracts an archive while enforcing host-owned limits.
// All limits are checked during preflight before the destination is modified,
// then rechecked while streaming the second pass.
func ExtractTarGzWithLimits(archivePath, dst string, limits ArchiveLimits) error {
	return ExtractTarGzContextWithLimits(context.Background(), archivePath, dst, limits)
}

// ExtractTarGzContextWithLimits extracts an archive with host-owned resource limits
// and stops promptly when ctx is cancelled, including during gzip decompression
// and file-body streaming. Cancellation before extraction leaves dst untouched.
func ExtractTarGzContextWithLimits(ctx context.Context, archivePath, dst string, limits ArchiveLimits) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := limits.validate(); err != nil {
		return err
	}
	// Retain one safely opened archive descriptor across preflight and
	// extraction. Reopening archivePath after validation would permit a path
	// replacement to substitute different bytes between the two passes.
	archiveFile, _, err := openArchiveSource(archivePath)
	if err != nil {
		return err
	}
	defer archiveFile.Close()
	if _, _, err := inspectArchive(ctx, archiveFile, limits); err != nil {
		return err
	}
	if _, err := os.Lstat(dst); errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(dst, 0o755); err != nil {
			return err
		}
	}
	info, err := os.Lstat(dst)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: destination %q is not a real directory", ErrManifestInvalid, dst)
	}
	root, err := os.OpenRoot(dst)
	if err != nil {
		return err
	}
	defer root.Close()
	return extractTarGzAtRootAndDigest(ctx, archiveFile, root, limits, "")
}

// ExtractTarGzContextWithLimitsAtRoot extracts into a retained directory handle.
// Replacing the path used to open root cannot redirect extracted files.
func ExtractTarGzContextWithLimitsAtRoot(ctx context.Context, archivePath string, root *os.Root, limits ArchiveLimits) error {
	return ExtractTarGzContextWithLimitsAtRootAndDigest(ctx, archivePath, root, limits, "")
}

// ExtractTarGzContextWithLimitsAtRootAndDigest verifies the compressed bytes
// consumed by extraction. The destination must remain unpublished until success.
func ExtractTarGzContextWithLimitsAtRootAndDigest(ctx context.Context, archivePath string, root *os.Root, limits ArchiveLimits, expectedDigest string) error {
	archiveFile, _, err := openArchiveSource(archivePath)
	if err != nil {
		return err
	}
	defer archiveFile.Close()
	return extractTarGzAtRootAndDigest(ctx, archiveFile, root, limits, expectedDigest)
}

func extractTarGzAtRootAndDigest(ctx context.Context, f *os.File, root *os.Root, limits ArchiveLimits, expectedDigest string) error {
	var expectedHex string
	if expectedDigest != "" {
		var err error
		expectedHex, err = canonicalFileDigest(expectedDigest)
		if err != nil {
			return err
		}
	}
	if root == nil {
		return errors.New("archive extraction root is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := limits.validate(); err != nil {
		return err
	}
	if f == nil {
		return errors.New("archive file is nil")
	}

	// Pass one validates every header and computes the common prefix without
	// retaining file bodies. Keeping only metadata makes memory use proportional
	// to the number of entries, not the total uncompressed archive size.
	entries, prefix, err := inspectArchive(ctx, f, limits)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Rewind the same open file descriptor and stream each body directly to its
	// confined destination. Reopening by path here would introduce an avoidable
	// path-replacement race between validation and extraction.
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	hasher := sha256.New()
	counter := &archiveHashWriter{writer: hasher}
	var compressed io.Reader = f
	if limits.MaxArchiveBytes > 0 {
		compressed = &archiveByteLimitReader{reader: f, remaining: limits.MaxArchiveBytes}
	}
	raw := bufio.NewReader(io.TeeReader(compressed, counter))
	gz, err := gzip.NewReader(contextReader{ctx: ctx, r: raw})
	if err != nil {
		return err
	}
	defer gz.Close()
	gz.Multistream(false)
	tr := tar.NewReader(gz)

	var extractedBytes int64
	for index, expected := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if err != nil {
			return fmt.Errorf("read archive entry %d during extraction: %w", index+1, err)
		}
		if hdr.Name != expected.name || hdr.Typeflag != expected.typ || hdr.Mode != expected.mode || hdr.Size != expected.size {
			return fmt.Errorf("%w: archive changed between validation and extraction at entry %d", ErrManifestInvalid, index+1)
		}

		rel := expected.name
		if after, ok := strings.CutPrefix(rel, prefix); ok {
			rel = after
		}
		rel = strings.TrimSuffix(rel, "/")
		if rel == "" {
			continue
		}
		if err := checkArchiveName(rel); err != nil {
			return err
		}

		switch expected.typ {
		case tar.TypeDir:
			if err := ensureArchiveDir(root, rel); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if limits.MaxFileBytes > 0 && expected.size > limits.MaxFileBytes {
				return fmt.Errorf("%w: file %q declares %d bytes (limit %d)", ErrArchiveLimitExceeded, rel, expected.size, limits.MaxFileBytes)
			}
			if limits.MaxTotalBytes > 0 && (expected.size > limits.MaxTotalBytes-extractedBytes) {
				return fmt.Errorf("%w: expanded bytes exceed %d", ErrArchiveLimitExceeded, limits.MaxTotalBytes)
			}
			extractedBytes += expected.size
			if err := ensureArchiveDir(root, path.Dir(rel)); err != nil {
				return err
			}
			if _, err := root.Lstat(rel); err == nil {
				return fmt.Errorf("%w: archive entry %q already exists in destination", ErrManifestInvalid, rel)
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			out, err := root.OpenFile(rel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, os.FileMode(expected.mode)&0o777)
			if err != nil {
				return err
			}
			_, copyErr := copyArchiveEntry(ctx, out, tr, expected.size)
			closeErr := out.Close()
			if copyErr != nil {
				return fmt.Errorf("extract archive entry %q: %w", rel, copyErr)
			}
			if closeErr != nil {
				return fmt.Errorf("close extracted archive entry %q: %w", rel, closeErr)
			}
		}
	}

	// Ensure the second pass has exactly the same number of entries as the
	// preflight pass and that the gzip/tar stream terminates cleanly.
	if _, err := tr.Next(); err != io.EOF {
		if err == nil {
			return fmt.Errorf("%w: archive gained entries between validation and extraction", ErrManifestInvalid)
		}
		return fmt.Errorf("finish archive extraction: %w", err)
	}
	// Finish the first gzip member so its checksum is verified. Hash trailing
	// raw bytes without decompressing additional members or expanding them.
	if _, err := io.Copy(io.Discard, contextReader{ctx: ctx, r: gz}); err != nil {
		return fmt.Errorf("finish compressed archive: %w", err)
	}
	if _, err := io.Copy(io.Discard, raw); err != nil {
		return fmt.Errorf("read trailing archive bytes: %w", err)
	}
	if err := gz.Close(); err != nil {
		return fmt.Errorf("finish compressed archive: %w", err)
	}
	if expectedHex != "" {
		info, err := f.Stat()
		if err != nil {
			return fmt.Errorf("stat extracted archive: %w", err)
		}
		if counter.count != info.Size() {
			return fmt.Errorf("%w: extraction consumed %d of %d archive bytes", ErrChecksumMismatch, counter.count, info.Size())
		}
		actual := hex.EncodeToString(hasher.Sum(nil))
		if actual != expectedHex {
			return fmt.Errorf("%w: extracted archive hashes to sha256:%s", ErrChecksumMismatch, actual)
		}
	}
	return nil
}

type archiveHashWriter struct {
	writer io.Writer
	count  int64
}
type archiveByteLimitReader struct {
	reader    io.Reader
	remaining int64
}

func (r *archiveByteLimitReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.remaining > 0 {
		if int64(len(p)) > r.remaining {
			p = p[:int(r.remaining)]
		}
		n, err := r.reader.Read(p)
		r.remaining -= int64(n)
		return n, err
	}
	// Probe one byte only after the configured ceiling is consumed. This
	// distinguishes an archive exactly at the limit from one that grew after
	// preflight, without allowing unbounded additional input to be consumed.
	var probe [1]byte
	n, err := r.reader.Read(probe[:])
	if n > 0 {
		return 0, fmt.Errorf("%w: compressed archive exceeds configured byte limit", ErrArchiveLimitExceeded)
	}
	return 0, err
}

func (w *archiveHashWriter) Write(p []byte) (int, error) {
	n, err := w.writer.Write(p)
	w.count += int64(n)
	return n, err
}

type archiveEntryMetadata struct {
	name string
	typ  byte
	mode int64
	size int64
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// copyArchiveEntry applies cancellation checks while streaming an entry body.
func copyArchiveEntry(ctx context.Context, dst io.Writer, src io.Reader, size int64) (int64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return io.CopyN(dst, contextReader{ctx: ctx, r: src}, size)
}

func newTarReader(ctx context.Context, f *os.File) (*tar.Reader, *gzip.Reader, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, nil, err
	}
	gz, err := gzip.NewReader(contextReader{ctx: ctx, r: f})
	if err != nil {
		return nil, nil, err
	}
	return tar.NewReader(gz), gz, nil
}

func inspectArchive(ctx context.Context, f *os.File, limits ArchiveLimits) ([]archiveEntryMetadata, string, error) {
	if limits.MaxArchiveBytes > 0 {
		info, err := f.Stat()
		if err != nil {
			return nil, "", fmt.Errorf("stat compressed archive: %w", err)
		}
		if !info.Mode().IsRegular() {
			return nil, "", fmt.Errorf("%w: compressed archive is not a regular file", ErrManifestInvalid)
		}
		if info.Size() > limits.MaxArchiveBytes {
			return nil, "", fmt.Errorf("%w: compressed archive is %d bytes (limit %d)", ErrArchiveLimitExceeded, info.Size(), limits.MaxArchiveBytes)
		}
	}
	tr, gz, err := newTarReader(ctx, f)
	if err != nil {
		return nil, "", err
	}
	defer gz.Close()

	var entries []archiveEntryMetadata
	seen := make(map[string]byte)
	hasDescendant := make(map[string]bool)
	var expandedBytes int64
	for {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, "", err
		}
		if hdr.Typeflag != tar.TypeDir && hdr.Typeflag != tar.TypeReg && hdr.Typeflag != tar.TypeRegA {
			return nil, "", fmt.Errorf("%w: archive entry %q has unsupported type %d", ErrManifestInvalid, hdr.Name, hdr.Typeflag)
		}
		clean := filepath.ToSlash(hdr.Name)
		if err := checkArchiveName(clean); err != nil {
			return nil, "", err
		}
		if limits.MaxEntries > 0 && len(entries) >= limits.MaxEntries {
			return nil, "", fmt.Errorf("%w: entry count exceeds %d", ErrArchiveLimitExceeded, limits.MaxEntries)
		}
		if limits.MaxPathBytes > 0 && len(clean) > limits.MaxPathBytes {
			return nil, "", fmt.Errorf("%w: path %q is %d bytes (limit %d)", ErrArchiveLimitExceeded, clean, len(clean), limits.MaxPathBytes)
		}
		if limits.MaxPathDepth > 0 && archivePathDepth(clean) > limits.MaxPathDepth {
			return nil, "", fmt.Errorf("%w: path %q exceeds depth %d", ErrArchiveLimitExceeded, clean, limits.MaxPathDepth)
		}
		normalizedName := strings.TrimSuffix(clean, "/")
		if _, exists := seen[normalizedName]; exists {
			return nil, "", fmt.Errorf("%w: duplicate archive entry %q", ErrManifestInvalid, normalizedName)
		}
		for parent := path.Dir(normalizedName); parent != "."; parent = path.Dir(parent) {
			if parentType, exists := seen[parent]; exists && parentType != tar.TypeDir {
				return nil, "", fmt.Errorf("%w: archive entry %q is nested beneath non-directory %q", ErrManifestInvalid, normalizedName, parent)
			}
			hasDescendant[parent] = true
		}
		if (hdr.Typeflag == tar.TypeReg || hdr.Typeflag == tar.TypeRegA) && hasDescendant[normalizedName] {
			return nil, "", fmt.Errorf("%w: archive file %q conflicts with an existing child path", ErrManifestInvalid, normalizedName)
		}
		seen[normalizedName] = hdr.Typeflag
		if hdr.Size < 0 {
			return nil, "", fmt.Errorf("%w: archive entry %q has negative size", ErrManifestInvalid, clean)
		}
		if hdr.Typeflag == tar.TypeReg || hdr.Typeflag == tar.TypeRegA {
			if limits.MaxFileBytes > 0 && hdr.Size > limits.MaxFileBytes {
				return nil, "", fmt.Errorf("%w: file %q declares %d bytes (limit %d)", ErrArchiveLimitExceeded, clean, hdr.Size, limits.MaxFileBytes)
			}
			if limits.MaxTotalBytes > 0 && hdr.Size > limits.MaxTotalBytes-expandedBytes {
				return nil, "", fmt.Errorf("%w: expanded bytes exceed %d", ErrArchiveLimitExceeded, limits.MaxTotalBytes)
			}
			expandedBytes += hdr.Size
		}
		entries = append(entries, archiveEntryMetadata{
			name: clean,
			typ:  hdr.Typeflag,
			mode: hdr.Mode,
			size: hdr.Size,
		})
	}

	// Determine the common top-level prefix only after seeing every header.
	prefix := ""
	if len(entries) > 0 {
		commonTop := topLevel(entries[0].name)
		if commonTop != "" {
			allShare := true
			for _, entry := range entries[1:] {
				if topLevel(entry.name) != commonTop {
					allShare = false
					break
				}
			}
			if allShare {
				prefix = commonTop + "/"
			}
		}
	}
	return entries, prefix, nil
}

func archivePathDepth(name string) int {
	trimmed := strings.TrimSuffix(name, "/")
	if trimmed == "" {
		return 0
	}
	return strings.Count(trimmed, "/") + 1
}

func topLevel(name string) string {
	name = filepath.ToSlash(name)
	trimmed := strings.Trim(name, "/")
	if trimmed == "" {
		return ""
	}
	if idx := strings.Index(trimmed, "/"); idx >= 0 {
		return trimmed[:idx]
	}
	return trimmed
}

// checkArchiveName rejects names that could resolve outside the extraction
// root on any supported platform. Tar names use forward slashes; backslashes
// are rejected so a name cannot become a parent separator on Windows.
func checkArchiveName(name string) error {
	trimmed := strings.TrimSuffix(filepath.ToSlash(name), "/")
	if trimmed == "" || strings.HasPrefix(trimmed, "/") || filepath.IsAbs(trimmed) || filepath.VolumeName(trimmed) != "" {
		return fmt.Errorf("%w: unsafe archive path %q", ErrManifestInvalid, name)
	}
	for _, part := range strings.Split(trimmed, "/") {
		if part == "" || part == "." || part == ".." || strings.ContainsRune(part, '\\') {
			return fmt.Errorf("%w: unsafe archive path %q", ErrManifestInvalid, name)
		}
	}
	return nil
}

// ensureArchiveDir creates each parent directory in turn, refusing to traverse
// an existing symlink or a non-directory component.
func ensureArchiveDir(root *os.Root, rel string) error {
	if rel == "" || rel == "." {
		return nil
	}
	current := ""
	for _, part := range strings.Split(rel, "/") {
		if current == "" {
			current = part
		} else {
			current += "/" + part
		}
		info, err := root.Lstat(current)
		if err == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: symlink in archive path %q", ErrManifestInvalid, current)
			}
			if !info.IsDir() {
				return fmt.Errorf("%w: non-directory in archive path %q", ErrManifestInvalid, current)
			}
			continue
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := root.Mkdir(current, 0o755); err != nil {
			return err
		}
	}
	return nil
}
