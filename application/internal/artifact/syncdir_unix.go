//go:build !windows

package artifact

import "os"

// syncDirectory persists directory-entry changes after atomic publication.
// The staged file is synced separately before rename; syncing its parent makes
// the rename durable across a system crash on filesystems that support it.
func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
