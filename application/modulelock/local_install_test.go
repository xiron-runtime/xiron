package modulelock

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestNewLocalArchiveResolverUsesLockedRegistryIdentity(t *testing.T) {
	root := t.TempDir()
	writeLocalModule(t, root, "@acme/app", "1.0.0")
	registry, err := NewLocalRegistry("workspace", root)
	if err != nil {
		t.Fatal(err)
	}
	candidates, err := registry.Candidates(context.Background(), "@acme/app")
	if err != nil {
		t.Fatal(err)
	}
	resolver, err := NewLocalArchiveResolver(registry)
	if err != nil {
		t.Fatal(err)
	}
	path, err := resolver(context.Background(), "@acme/app", candidates[0].Module)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	if _, err := NewLocalArchiveResolver(registry, registry); err == nil {
		t.Fatal("duplicate registry names accepted")
	}
	if _, err := resolver(context.Background(), "@acme/app", Module{
		Version: "1.0.0",
		Source:  Source{Type: "github", Identity: "github:acme/app"},
	}); err == nil {
		t.Fatal("remote source accepted by local-only resolver")
	}
}

func TestInstallLockedFromLocalRegistriesPreflightsMissingRegistry(t *testing.T) {
	lock := New()
	lock.Modules["@acme/app"] = testLockedModule("1.0.0", nil)
	lock.Modules["@acme/app"] = func() Module {
		module := lock.Modules["@acme/app"]
		module.Source = Source{Type: "local", Identity: "local:missing/@acme/app@1.0.0"}
		return module
	}()
	_, err := InstallLockedFromLocalRegistries(context.Background(), lock, InstallOptions{
		CASRoot:     filepath.Join(t.TempDir(), "cas"),
		InstallRoot: filepath.Join(t.TempDir(), "modules"),
	})
	if err == nil {
		t.Fatal("missing local registry accepted")
	}
}
