package artifact

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/xiron-runtime/xiron/shared/runtimepin"
)

// ReferenceKind identifies a durable root that keeps a content object reachable.
type ReferenceKind string

const (
	ReferenceGlobalInstall ReferenceKind = "global-install"
	ReferenceProjectLock   ReferenceKind = "project-lock"
	ReferenceBuildArtifact ReferenceKind = "build-artifact"
	ReferenceExecution     ReferenceKind = "execution"
	ReferenceWorker        ReferenceKind = "worker"
)

// ObjectReference is a durable reachability edge from an owner to a CAS object.
// Owner must be a stable identifier (for example a normalized project path).
type ObjectReference struct {
	Kind      ReferenceKind `json:"kind"`
	Owner     string        `json:"owner"`
	Digest    string        `json:"digest"`
	CreatedAt time.Time     `json:"created_at"`
}

// ReferenceCatalog persists reachability metadata separately from immutable blobs.
// It intentionally has no deletion/GC operation: callers must first establish
// process containment and generation-pin guarantees on every supported platform.
type ReferenceCatalog struct {
	root string
}

func NewReferenceCatalog(root string) (*ReferenceCatalog, error) {
	if strings.TrimSpace(root) == "" {
		return nil, fmt.Errorf("reference catalog root is required")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Err¶»§q«^