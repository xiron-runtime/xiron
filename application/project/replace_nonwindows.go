//go:build !windows

package project

import (
	"fmt"
	"os"
	"path/filepath"
)

// replaceFile atomically replaces destination with source and syncs the
// containing directory so the rename is durable before returning.
func replaceFile(source, destination string) error {
	if err := os.Rename(source, destination); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(destination))
	if err != nil {
		return fmt.Errorf("open replacement directory: %w", err)
	}
	syncErr := dir.Sync()
	closeErr := dir.Close()
	if syncErr != nil {
		return fmt.Errorf("sync replacement directory: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close replacement directory: %w", closeErr)
	}
	return nil
}
