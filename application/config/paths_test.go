package config

import (
	"path/filepath"
	"testing"
)

func setPathTestHome(t *testing.T, home, configRoot string) {
	t.Helper()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("XDG_CONFIG_HOME", configRoot)
	t.Setenv("APPDATA", configRoot)
}

func TestGlobalConfigPathUsesXironDirectory(t *testing.T) {
	home := t.TempDir()
	configRoot := filepath.Join(home, "config")
	setPathTestHome(t, home, configRoot)

	got, err := GlobalConfigPath()
	if err != nil {
		t.Fatalf("GlobalConfigPath: %v", err)
	}
	want := filepath.Join(configRoot, "xiron", "config.yaml")
	if got != want {
		t.Fatalf("GlobalConfigPath = %q, want %q", got, want)
	}
}

func TestDefaultLocalSocketUsesXironEnvironmentAndDefault(t *testing.T) {
	home := t.TempDir()
	setPathTestHome(t, home, filepath.Join(home, "config"))
	t.Setenv("XIRON_SOCKET", "/run/xiron/engine.sock")
	if got := DefaultLocalSocket(); got != "/run/xiron/engine.sock" {
		t.Fatalf("DefaultLocalSocket = %q, want environment override", got)
	}

	t.Setenv("XIRON_SOCKET", "")
	want := filepath.Join(home, ".xiron", "xiron-engine.sock")
	if got := DefaultLocalSocket(); got != want {
		t.Fatalf("DefaultLocalSocket = %q, want %q", got, want)
	}
}

func TestDefaultDataDirUsesXironEnvironmentAndDefault(t *testing.T) {
	home := t.TempDir()
	setPathTestHome(t, home, filepath.Join(home, "config"))
	t.Setenv("XIRON_DATA_DIR", "/var/lib/xiron")
	if got := DefaultDataDir(); got != "/var/lib/xiron" {
		t.Fatalf("DefaultDataDir = %q, want environment override", got)
	}

	t.Setenv("XIRON_DATA_DIR", "")
	want := filepath.Join(home, ".local", "share", "xiron")
	if got := DefaultDataDir(); got != want {
		t.Fatalf("DefaultDataDir = %q, want %q", got, want)
	}
}
