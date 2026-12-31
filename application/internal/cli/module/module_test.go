package module

import (
	"path/filepath"
	"testing"

	"github.com/xiron-runtime/xiron/application/config"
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

func TestMergeRegistryDefinitionsUsesProjectConfigAndCLIOverrides(t *testing.T) {
	got, err := mergeRegistryDefinitions([]config.ModuleRegistry{
		{Name: "workspace", Path: "./registry"},
		{Name: "vendor", Path: "./vendor-registry"},
	}, []string{"workspace=./override", "private=./private"})
	if err != nil {
		t.Fatalf("merge registry definitions: %v", err)
	}
	want := []config.ModuleRegistry{
		{Name: "workspace", Path: "./override"},
		{Name: "vendor", Path: "./vendor-registry"},
		{Name: "private", Path: "./private"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("registry[%d] = %#v, want %#v", i, got[i], want[i])
		}
	}
}

func TestMergeRegistryDefinitionsRejectsInvalidAndDuplicateConfiguration(t *testing.T) {
	cases := []struct {
		name       string
		configured []config.ModuleRegistry
		overrides  []string
	}{
		{name: "empty configured path", configured: []config.ModuleRegistry{{Name: "workspace"}}},
		{name: "duplicate configured name", configured: []config.ModuleRegistry{{Name: "workspace", Path: "./a"}, {Name: "workspace", Path: "./b"}}},
		{name: "malformed override", overrides: []string{"workspace"}},
		{name: "empty override path", overrides: []string{"workspace="}},
		{name: "duplicate overrides", overrides: []string{"workspace=./a", "workspace=./b"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := mergeRegistryDefinitions(tc.configured, tc.overrides); err == nil {
				t.Fatal("expected registry definition error")
			}
		})
	}
}
