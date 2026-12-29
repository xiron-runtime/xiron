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

	name := filepath.Base(dst)
	if name == "." || name == ".." || strings.HasSuffix(dst, string(os.PathSeparator)) {
		return fmt.Errorf("%w: invalid archive destination %q", ErrManifestInvalid, dst)
	}
	root, err := openArchiveDirectoryRoot(filepath.Dir(dst))
	if err != nil {
		return err
	}
	defer root.Close()
	return writeArchiveAtomicallyAt(root, name, func(tmp *os.File) error {
		return writeArchive(tmp, entries)
	})
}

// openArchiveDirectoryRoot validates and retains the output directory so
// archive publication cannot be redirected by replacing a path ancestor.
func openArchiveDirectoryRoot(dir string) (*os.Root, error) {
	if err := ensureRealDirectoryPath(dir); err != nil {
		return nil, err
	}
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(absolute)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, fmt.Errorf("%w: archive output directory is not a real directory", ErrManifestInvalid)
	}
	root, err := os.OpenRoot(absolute)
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
		return nil, fmt.Errorf("%w: archive output directory changed while opening", ErrManifestInvalid)
	}
	return root, nil
}

// writeArchiveAtomicallyAt stages, syncs, and renames a file through a retained
// directory root. The destination is never opened or truncated.
func writeArchiveAtomicallyAt(root *os.Root, name string, write func(*os.File) error) error {
	if root == nil || name == "" || filepath.Base(name) != name || name == "." || name == ".." {
		return fmt.Errorf("%w: invalid archive output name %q", ErrManifestInvalid, name)
	}
	stageName, err := newCASStageName()
	if err != nil {
		return err
	}
	f, err := root.OpenFile(stageName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	published := false
	defer func() {
		if !published {
			_ = root.Remove(stageName)
		}
	}()
	if err := write(f); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync staged archive output: %w", err)
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := root.Rename(stageName, name); err != nil {
		return err
	}
	published = true
	if err := syncRootDirectory(root, "."); err != nil {
		return fmt.Errorf("sync archive output directory after publishing %s: %w", name, err)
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


// openArchiveSource opens a regular source file without traversing symlinked
// ancestors. Every directory transition is made through a retained os.Root.
func openArchiveSource(path string) (*os.File, os.FileInfo, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, nil, err
	}
	absolute = filepath.Clean(absolute)
	volume := filepath.VolumeName(absolute)
	rootPath := volume + string(os.PathSeparator)
	remaining := strings.TrimPrefix(absolute, rootPath)
	components := strings.Split(remaining, string(os.PathSeparator))
	if len(components) == 0 || components[len(components)-1] == "" || components[len(components)-1] == "." || components[len(components)-1] == ".." {
		return nil, nil, fmt.Errorf("%w: invalid archive source path", ErrManifestInvalid)
	}
	root, err := os.OpenRoot(rootPath)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = root.Close() }()
	for _, component := range components[:len(components)-1] {
		if component == "" || component == "." {
			continue
		}
		info, err := root.Lstat(component)
		if err != nil {
			return nil, nil, err
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return nil, nil, fmt.Errorf("%w: archive source ancestor %q is not a real directory", ErrManifestInvalid, component)
		}
		next, err := root.OpenRoot(component)
		if err != nil {
			return nil, nil, err
		}
		f, err := next.Open(".")
		if err != nil {
			_ = next.Close()
			return nil, nil, err
		}
		opened, statErr := f.Stat()
		_ = f.Close()
		if statErr != nil {
			_ = next.Close()
			return nil, nil, statErr
		}
		if !opened.IsDir() || !os.SameFile(info, opened) {
			_ = next.Close()
			return nil, nil, fmt.Errorf("%w: archive source ancestor %q changed while opening", ErrManifestInvalid, component)
		}
		if err := root.Close(); err != nil {
			_ = next.Close()
			return nil, nil, err
		}
		root = next
	}
	name := components[len(components)-1]
	info, err := root.Lstat(name)
	if err != nil {
		return nil, nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%w: archive source is not a regular file", ErrManifestInvalid)
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, nil, err
	}
	opened, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		_ = f.Close()
		return nil, nil, fmt.Errorf("%w: archive source changed while opening", ErrManifestInvalid)
	}
	return f, opened, nil
}

// writeArchiveFile rejects non-regular sources and preserves only the
// executable bit. The size and mode are taken from the opened file so the tar
// header describes exactly the bytes that follow.
func writeArchiveFile(tw *tar.Writer, file ArchiveFile) error {
	src, info, err := openArchiveSource(file.Path)
	if err != nil {
		return fmt.Errorf("archive entry %q source %q: %w", file.Name, file.Path, err)
	}
	defer src.Close()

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
	archiveName := filepath.Base(dst)
	if dst == "" || archiveName == "." || archiveName == ".." || strings.HasSuffix(dst, string(os.PathSeparator)) {
		return fmt.Errorf("%w: invalid archive destination %q", ErrManifestInvalid, dst)
	}
	root, err := openArchiveDirectoryRoot(filepath.Dir(dst))
	if err != nil {
		return err
	}
	defer root.Close()
	return writeArchiveAtomicallyAt(root, "SHA256SUMS", func(f *os.File) error {
		if _, err := fmt.Fprintf(f, "%s  %s\n", hex, archiveName); err != nil {
			return fmt.Errorf("write SHA256SUMS: %w", err)
		}
		return nil
	})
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
