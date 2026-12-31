//go:build !windows

package modulelock

import (
	"fmt"
	"os"
	"path/filepath"
)

func replaceFile(source, destination string) error {
	if err := os.Rename(source, destination); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(destination))
	if err != nil {
		return fmt.Errorf("open lock directory: %w", err)
	}
	syncErr, closeErr := dir.Sync(), dir.Close()
	if syncErr != nil {
		return fmt.Errorf("sync lock directory: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close lock directory: %w", closeErr)
	}
	return nil
}
