//go:build windows

package artifact

// Windows does not expose portable directory-handle flushing through os.File.
// The staged object itself is flushed before rename; directory-entry durability
// remains governed by the filesystem and Windows rename semantics.
func syncDirectory(path string) error {
	return nil
}
