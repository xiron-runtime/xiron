package artifact

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// ObjectState describes the result of a read-only CAS inventory check.
type ObjectState string

const (
	ObjectVerified ObjectState = "verified"
	ObjectCorrupt  ObjectState = "corrupt"
	ObjectUnsafe   ObjectState = "unsafe"
)

// ObjectInfo is a point-in-time description of one entry in the file CAS.
// Inventory never quarantines or removes entries; callers can inspect damage
// before deciding whether a repair operation is appropriate.
type ObjectInfo struct {
	Digest     string            `json:"digest"`
	Path       string            `json:"path"`
	Size       int64             `json:"size_bytes"`
	State      ObjectState       `json:"state"`
	Reason     string            `json:"reason,omitempty"`
	References []ObjectReference `json:"references,omitempty"`
}

// Inventory enumerates the CAS object namespace and verifies every object
// without mutating it. Temporary publication files and lock/quarantine data
// are deliberately excluded. Entries outside the canonical one-file-per-digest
// layout are reported as unsafe instead of being silently ignored.
func (s *FileCAS) Inventory(ctx context.Context) ([]ObjectInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	root := filepath.Join(s.root, "sha256")
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return []ObjectInfo{}, nil
	}
	if er¶»§q«^