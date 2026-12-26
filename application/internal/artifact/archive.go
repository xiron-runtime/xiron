package artifact

import (
	"archive/tar"
	"compress/gzip"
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
)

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
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()

	if _, err := os.Lstat(dst); errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(dst, 0o755); err != nil {
			return err
		}
	}
	info, err := os.Lstat(dst)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: destination %q is a symbolic link", ErrManifestInvalid, dst)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: destination %q is not a directory", ErrManifestInvalid, dst)
	}
	root, err := os.OpenRoot(dst)
	if err != nil {
		return err
	}
	defer root.Close()

	// Pass one validates every header and computes the common prefix without
	// retaining file bodies. Keeping only metadata makes memory use proportional
	// to the number of entries, not the total uncompressed archive size.
	entries, prefix, err := inspectArchive(f)
	if err != nil {
		return err
	}

	// Rewind the same open file descriptor and stream each body directly to its
	// confined destination. Reopening by path here would introduce an avoidable
	// path-replacement race between validation and extraction.
	tr, gz, err := newTarReader(f)
	if err != nil {
		return err
	}
	defer gz.Close()

	for index, expected := range entries {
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
			_, copyErr := io.CopyN(out, tr, expected.size)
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
	return nil
}

type archiveEntryMetadata struct {
	name string
	typ  byte
	mode int64
	size int64
}

func newTarReader(f *os.File) (*tar.Reader, *gzip.Reader, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, nil, err
	}
	gz, err := gzip.NewReader(f)
	if err != nil {
		return nil, nil, err
	}
	return tar.NewReader(gz), gz, nil
}

func inspectArchive(f *os.File) ([]archiveEntryMetadata, string, error) {
	tr, gz, err := newTarReader(f)
	if err != nil {
		return nil, "", err
	}
	defer gz.Close()

	var entries []archiveEntryMetadata
	for {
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
