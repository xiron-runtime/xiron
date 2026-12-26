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
	ErrManifestInvalid   = errors.New("invalid artifact manifest")
	ErrIntegrityConflict = errors.New("artifact integrity conflict")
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
	if err ¶»§q«^