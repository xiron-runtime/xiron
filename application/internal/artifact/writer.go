package artifact

import (
	"archive/tar"
	"compress/gzip"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// ArchiveFile describes one regular file to include in a tar.gz archive. Name
// is a slash-separated path relative to the archive root; Path is the file on
// disk whose bytes are written.
type ArchiveFile struct {
	Name string
	Path string
}

// WriteTarGz writes a deterministic gzip-compressed tar archive at dst from
// files. It shares the extraction-side name rule (checkArchiveName), so every
// archive it produces can be read by ExtractTarGz without ambiguity.
//
// Entries are sorted by name, contain only regular files, carry permission
// bits derived solely from the source executable bit, and use a fixed
// modification time. Equal inputs therefore produce equal archive bytes,
// which makes the archive digest a stable package identity. The archive is
// written to a temporary file in dst's directory and renamed into place, so a
// failure never leaves a partial archive at dst.
func WriteTarGz(dst string, files []ArchiveFile) error {
	if dst == "" {
		return fmt.Errorf("archive destination is empty")
	}
	if len(files) == 0 {
		return fmt.Errorf("archive has no files")
	}

	entries := append([]ArchiveFile(nil), files...)
	seen := make(map[string]struct{}, len(entries))
	for _, file := range entries {
		if err := checkArchiveName(file.Name); err != nil {
			return err
		}
		if file.Path == "" {
			return fmt.Errorf("archive entry %q has no source path", file.Name)
		}
		if _, duplicate := seen[file.Name]; duplicate {
			return fmt.Errorf("%w: duplicate archive entry %q", ErrManifestInvalid, file.Name)
		}
		seen[file.Name] = struct{}{}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })

	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".xiron-archive-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)

	if err := writeArchive(tmp, entries); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync staged archive: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		return err
	}
	if err := syncDirectory(dir); err != nil {
		return fmt.Errorf("sync archive directory after publishing %s: %w", dst, err)
	}
	return nil
}

// writeArchive streams entries into tmp. Keeping it separate lets WriteTarGz
// own temporary-file cleanup while this function owns writer lifecycle.
func writeArchive(tmp *os.File, entries []ArchiveFile) error {
	gz := gzip.NewWriter(tmp)
	tw := tar.NewWriter(gz)

	for _, file := range entries {
		if err := writeArchiveFile(tw, file); err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return gz.Close()
}

// writeArchiveFile rejects non-regular sources and preserves only the
// executable bit. The size and mode are taken from the opened file so the tar
// header describes exactly the bytes that follow.
func writeArchiveFile(tw *tar.Writer, file ArchiveFile) error {
	sourceInfo, err := os.Lstat(file.Path)
	if err != nil {
		return fmt.Errorf("archive entry %q source %q: %w", file.Name, file.Path, err)
	}
	if !sourceInfo.Mode().IsRegular() {
		return fmt.Errorf("%w: archive entry %q source %q is not a regular file", ErrManifestInvalid, file.Name, file.Path)
	}

	src, err := os.Open(file.Path)
	if err != nil {
		return fmt.Errorf("archive entry %q source %q: %w", file.Name, file.Path, err)
	}
	defer src.Close()

	info, err := src.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || !os.SameFile(sourceInfo, info) {
		return fmt.Errorf("%w: archive entry %q source %q changed while opening", ErrManifestInvalid, file.Name, file.Path)
	}

	mode := int64(0o644)
	if info.Mode()&0o111 != 0 {
		mode = 0o755
	}
	hdr := &tar.Header{
		Name:     file.Name,
		Mode:     mode,
		Size:     info.Size(),
		ModTime:  time.Unix(0, 0).UTC(),
		Typeflag: tar.TypeReg,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	written, err := io.CopyN(tw, src, info.Size())
	if err != nil {
		return err
	}
	if written != info.Size() {
		return fmt.Errorf("%w: archive entry %q changed while reading", ErrManifestInvalid, file.Name)
	}
	var extra [1]byte
	if n, readErr := src.Read(extra[:]); n != 0 || (readErr != nil && readErr != io.EOF) {
		if readErr != nil && readErr != io.EOF {
			return readErr
		}
		return fmt.Errorf("%w: archive entry %q grew while reading", ErrManifestInvalid, file.Name)
	}
	return nil
}

// WriteSHA256SUMS writes a SHA256SUMS file next to the archive at dst.
// The archiveDigest is the SHA-256 hex digest of the archive bytes (without the
// "sha256:" prefix). The SUMS file uses the standard sha256sum format:
//
//	<hexdigest>  <archive-basename>
//
// If dst already has a SHA256SUMS file at the same path with "SHA256SUMS" name,
// it is overwritten. An error is returned if the digest is not a valid 64-hex
// string.
func WriteSHA256SUMS(dst string, archiveDigest string) error {
	hex := strings.TrimPrefix(archiveDigest, "sha256:")
	if len(hex) != sha256.Size*2 {
		return fmt.Errorf("invalid archive digest %q: expected %x-length hex string", archiveDigest, sha256.Size)
	}
	if !validHex(hex) {
		return fmt.Errorf("invalid archive digest %q: expected 64 hex characters, got %q", archiveDigest, hex)
	}

	dir := filepath.Dir(dst)
	sumsPath := filepath.Join(dir, "SHA256SUMS")

	archiveName := filepath.Base(dst)

	f, err := os.Create(sumsPath)
	if err != nil {
		return fmt.Errorf("write SHA256SUMS %s: %w", sumsPath, err)
	}
	defer f.Close()

	if _, err := fmt.Fprintf(f, "%s  %s\n", hex, archiveName); err != nil {
		return fmt.Errorf("write SHA256SUMS %s: %w", sumsPath, err)
	}

	return f.Sync()
}

// validHex reports whether s is a string of 64 hexadecimal digits.
func validHex(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}
