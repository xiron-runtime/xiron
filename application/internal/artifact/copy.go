package artifact

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// CopyDir recursively copies a real directory tree rooted at src into dst.
// Symbolic links and special files are rejected; file contents are streamed
// so a large source file is not buffered entirely in memory. Regular files
// retain their executable bit (normalized to 0755 or 0644), while all other
// metadata is deliberately not preserved.
func CopyDir(src, dst string) error {
	return CopyDirContext(context.Background(), src, dst)
}

// CopyDirContext recursively copies a tree and observes cancellation between
// directory entries and during every file transfer. A cancelled copy may
// leave already completed entries in dst; callers should discard that staging
// directory rather than treating it as a complete tree.
func CopyDirContext(ctx context.Context, src, dst string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	source, err := openTreeRoot(src)
	if err != nil {
		return err
	}
	defer source.Close()

	destination, err := openTreeRoot(dst)
	if err != nil {
		return err
	}
	defer destination.Close()

	return copyTreeDirectory(ctx, source, destination, ".")
}

func copyTreeDirectory(ctx context.Context, source, destination *os.Root, dir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sourceDir, err := openTreeDirectory(source, dir)
	if err != nil {
		return err
	}
	entries, readErr := sourceDir.ReadDir(-1)
	closeErr := sourceDir.Close()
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

		info, err := source.Lstat(rel)
		if err != nil {
			return err
		}
		switch {
		case info.Mode()&os.ModeSymlink != 0:
			return invalidTreePath(rel, "symbolic links are not allowed in a copied tree")
		case info.IsDir():
			child, err := openTreeDirectory(source, rel)
			if err != nil {
				return err
			}
			if err := child.Close(); err != nil {
				return err
			}
			if err := ensureCopyDirectory(destination, rel); err != nil {
				return err
			}
			if err := copyTreeDirectory(ctx, source, destination, rel); err != nil {
				return err
			}
		case info.Mode().IsRegular():
			in, sourceInfo, err := openTreeFile(source, rel)
			if err != nil {
				return err
			}

			if _, err := destination.Lstat(rel); err == nil {
				_ = in.Close()
				return invalidTreePath(rel, "destination entry already exists")
			} else if !errors.Is(err, os.ErrNotExist) {
				_ = in.Close()
				return err
			}

			mode := os.FileMode(0o644)
			if sourceInfo.Mode().Perm()&0o111 != 0 {
				mode = 0o755
			}
			out, err := destination.OpenFile(rel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
			if err != nil {
				_ = in.Close()
				return err
			}

			_, copyErr := copyWithContext(ctx, out, in)
			inputCloseErr := in.Close()
			if copyErr != nil {
				_ = out.Close()
				return copyErr
			}
			if inputCloseErr != nil {
				_ = out.Close()
				return inputCloseErr
			}
			if err := out.Chmod(mode); err != nil {
				_ = out.Close()
				return err
			}
			if err := out.Close(); err != nil {
				return err
			}
		default:
			return invalidTreePath(rel, "special files are not allowed in a copied tree")
		}
	}
	return nil
}

func ensureCopyDirectory(root *os.Root, rel string) error {
	info, err := root.Lstat(rel)
	if err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return invalidTreePath(rel, "destination path is not a real directory")
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return root.Mkdir(rel, 0o755)
}

// CopyFile copies one regular source file to a new destination using rooted
// opens and streaming I/O. The destination parent must already exist and the
// destination leaf must not exist. mode supplies the destination permissions;
// all source metadata other than its bytes is deliberately ignored.
func CopyFile(src, dst string, mode os.FileMode) error {
	return CopyFileContext(context.Background(), src, dst, mode)
}

// CopyFileContext copies a regular file while observing cancellation. An
// incomplete destination is removed before returning an error.
func CopyFileContext(ctx context.Context, src, dst string, mode os.FileMode) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	sourceRoot, err := openTreeRoot(filepath.Dir(src))
	if err != nil {
		return err
	}
	defer sourceRoot.Close()

	sourceName := filepath.Base(src)
	in, _, err := openTreeFile(sourceRoot, sourceName)
	if err != nil {
		return err
	}
	defer in.Close()

	destinationRoot, err := openTreeRoot(filepath.Dir(dst))
	if err != nil {
		return err
	}
	defer destinationRoot.Close()

	destinationName := filepath.Base(dst)
	if destinationName == "" || destinationName == "." || destinationName == ".." {
		return invalidTreePath(destinationName, "destination file name is invalid")
	}
	if _, err := destinationRoot.Lstat(destinationName); err == nil {
		return invalidTreePath(destinationName, "destination entry already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	out, err := destinationRoot.OpenFile(destinationName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode.Perm())
	if err != nil {
		return err
	}
	complete := false
	defer func() {
		if !complete {
			_ = destinationRoot.Remove(destinationName)
		}
	}()

	_, copyErr := copyWithContext(ctx, out, in)
	inputCloseErr := in.Close()
	if copyErr != nil {
		_ = out.Close()
		return copyErr
	}
	if inputCloseErr != nil {
		_ = out.Close()
		return inputCloseErr
	}
	if err := out.Chmod(mode.Perm()); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	complete = true
	return nil
}
