//go:build windows

package project

import "golang.org/x/sys/windows"

// replaceFile atomically replaces destination with source. WRITE_THROUGH
// asks Windows not to return until the move has been flushed to disk.
func replaceFile(source, destination string) error {
	return windows.MoveFileEx(
		source,
		destination,
		windows.MOVEFILE_REPLACE_EXISTING|windows.MOVEFILE_WRITE_THROUGH,
	)
}
