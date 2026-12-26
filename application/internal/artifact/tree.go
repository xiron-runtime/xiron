package artifact

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
)

// treeFile records the identity observed while enumerating a source tree. The
// same-file check during hashing prevents a replaced path from silently
// changing the tree between enumeration and content reads.
type treeFile struct {
	path string
	info os.FileInfo
}

// openTreeRoot opens a directory tree without accepting a symbolic-link root.
// The root's opened identity is compared with the initial Lstat result so a
// path replacement between inspection and open fails closed.
func openTreeRoot(path string) (*os.Root, error) {
	if path == "" {
		return nil, invalidTreePath(path, "tree root path is empty")
	}
	// Clean trailing separators before Lstat: on several platforms a path
	// ending in a separator can cause the final symlink component to be
	// resolved as a directory rather than reported as a symlink.
	path = filepath.Clean(path)
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, invalidTreePath(path, "tree root is not a real directory")
	}

	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	dir, err := openTreeDirectory(root, ".")
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	if err := dir.Close(); err != nil {
		_ = root.Close()
		return nil, err
	}
	return root, nil
}

// openTreeDirectory opens a directory relative to a previously opened root.
// Lstat rejects links and SameFile detects replacement between Lstat and
// opening. The returned descriptor remains attached to the checked directory.
func openTreeDirectory(root *os.Root, rel string) (*os.File, error) {
	info, err := root.Lstat(rel)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, invalidTreePath(rel, "tree entry is not a real directory")
	}

	dir, err := root.Open(rel)
	if err != nil {
		return nil, err
	}
	openedInfo, err := dir.Stat()
	if err != nil {
		_ = dir.Close()
		return nil, err
	}
	if !os.SameFile(info, openedInfo) {
		_ = dir.Close()
		return nil, invalidTreePath(rel, "tree directory changed while opening")
	}
	return dir, nil
}

// openTreeFile opens a regular file relative to a checked root. It rejects
// symbolic links and special files, and verifies that the opened file is the
// same file inspected by Lstat.
func openTreeFile(root *os.Root, rel string) (*os.File, os.FileInfo, error) {
	info, err := root.Lstat(rel)
	if err != nil {
		return nil, nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, nil, invalidTreePath(rel, "tree entry is not a regular file")
	}

	file, err := root.Open(rel)
	if err != nil {
		return nil, nil, err
	}
	openedInfo, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, err
	}
	if !openedInfo.Mode().IsRegular() || !os.SameFile(info, openedInfo) {
		_ = file.Close()
		return nil, nil, invalidTreePath(rel, "tree file changed while opening")
	}
	return file, info, nil
}

// collectTreeFiles enumerates only regular files and real directories. It
// uses descriptors rooted at the opened directory instead of following
// filesystem paths outside the tree.
func collectTreeFiles(ctx context.Context, root *os.Root, dir string, files *[]treeFile) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	current, err := openTreeDirectory(root, dir)
	if err != nil {
		return err
	}
	entries, readErr := current.ReadDir(-1)
	closeErr := current.Close()
	if readErr != nil {
		return readErr
	}
	if closeErr != nil {
		return closeErr
	}

	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		rel := entry.Name()
		if dir != "." {
			rel = filepath.Join(dir, entry.Name())
		}

		info, err := root.Lstat(rel)
		if err != nil {
			return err
		}
		switch {
		case info.Mode()&os.ModeSymlink != 0:
			return invalidTreePath(rel, "symbolic links are not allowed in a tree")
		case info.IsDir():
			if err := collectTreeFiles(ctx, root, rel, files); err != nil {
				return err
			}
		case info.Mode().IsRegular():
			file, observed, err := openTreeFile(root, rel)
			if err != nil {
				return err
			}
			if err := file.Close(); err != nil {
				return err
			}
			*files = append(*files, treeFile{
				path: filepath.ToSlash(rel),
				info: observed,
			})
		default:
			return invalidTreePath(rel, "special files are not allowed in a tree")
		}
	}
	return nil
}

func invalidTreePath(path, reason string) error {
	return fmt.Errorf("%w: %s %q", ErrManifestInvalid, reason, path)
}
