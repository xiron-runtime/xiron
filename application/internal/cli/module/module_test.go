package module

import (
	"path/filepath"
	"testing"

	"github.com/xiron-runtime/xiron/application/modulelock"
)

func TestProjectLockPath(t *testing.T) {
	root := t.TempDir()
	if got, want := projectLockPath(root, ""), filepath.Join(root, modulelock.FileName); got != want {
		t.Fatalf("default lock path = %q, want %q", got, want)
	}
	if got, want := projectLockPath(root, "locks/project.lock"), filepath.Join(root, "locks", "project.lock"); got != want {
		t.Fatalf("relative lock path = %q, want %q", got, want)
	}
	absolute := filepath.Join(root, "absolute.lock")
	if got := projectLockPath(root, absolute); got != absolute {
		t.Fatalf("absolute lock path = %q, want %q", got, absolute)
	}
}
