package config

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestModulesConfigLoadsAndExpandsLocalRoots(t *testing.T) {
	cfg, err := loadProjectConfig(t, "xiron.config.yaml", "modules:\n  dependencies:\n    \"@acme/orders\": \"^1.2.0\"\n  localModules:\n    - ./modules\n")
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if got := cfg.Modules.Dependencies["@acme/orders"]; got != "^1.2.0" {
		t.Fatalf("constraint = %q", got)
	}
	if got, want := cfg.Modules.LocalModules[0], filepath.Join(cfg.ProjectDir, "modules"); got != want {
		t.Fatalf("local root = %q, want %q", got, want)
	}
}

func TestModulesConfigRejectsInvalidDeclarations(t *testing.T) {
	tests := []struct {
		name, content, want string
	}{
		{"invalid ID", "modules:\n  dependencies:\n    acme/orders: ^1.0.0\n", "invalid Module ID"},
		{"empty constraint", "modules:\n  dependencies:\n    \"@acme/orders\": \"\"\n", "explicit SemVer constraint"},
		{"invalid constraint", "modules:\n  dependencies:\n    \"@acme/orders\": definitely\n", "invalid SemVer constraint"},
		{"empty root", "modules:\n  localModules: [\"\"]\n", "path must not be empty"},
		{"duplicate root", "modules:\n  localModules: [./modules, ./modules/]\n", "duplicate local Module root"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadProjectConfig(t, "xiron.config.yaml", tt.content)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestGlobalConfigRejectsModules(t *testing.T) {
	_, err := loadGlobalConfig(t, "modules:\n  dependencies: {}\n")
	if err == nil || !strings.Contains(err.Error(), "modules") {
		t.Fatalf("error = %v, want modules denied", err)
	}
}

func TestModulesConfigLoadsAndValidatesLocalRegistries(t *testing.T) {
	cfg, err := loadProjectConfig(t, "xiron.config.yaml", "modules:\n  registries:\n    - name: workspace\n      path: ./registry\n")
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if got, want := cfg.Modules.Registries[0].Path, filepath.Join(cfg.ProjectDir, "registry"); got != want {
		t.Fatalf("registry path = %q, want %q", got, want)
	}
	for _, content := range []string{
		"modules:\n  registries:\n    - name: workspace\n      path: ./one\n    - name: workspace\n      path: ./two\n",
		"modules:\n  registries:\n    - name: workspace\n      path: \"\"\n",
	} {
		if _, err := loadProjectConfig(t, "xiron.config.yaml", content); err == nil {
			t.Fatalf("invalid registry config accepted: %s", content)
		}
	}
}
