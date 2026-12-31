package utils

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/xiron-runtime/xiron/application/config"
	"github.com/xiron-runtime/xiron/application/project"
)

func TestAuthoringInputsIncludeLocalModuleRoots(t *testing.T) {
	root := t.TempDir()
	entry := filepath.Join(root, "index.ts")
	if err := os.WriteFile(entry, []byte("export default {};"), 0o644); err != nil {
		t.Fatal(err)
	}
	moduleRoot := filepath.Join(root, "workspace-modules")
	if err := os.MkdirAll(moduleRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	moduleSource := filepath.Join(moduleRoot, "xiron.module.json")
	if err := os.WriteFile(moduleSource, []byte("{\"version\":1}"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := config.Config{Modules: config.ModulesConfig{LocalModules: []string{moduleRoot}}}
	first, err := AuthoringInputs(root, cfg, entry)
	if err != nil {
		t.Fatalf("authoring inputs: %v", err)
	}
	firstFingerprint, err := project.ComputeFingerprint(first)
	if err != nil {
		t.Fatalf("first fingerprint: %v", err)
	}
	if err := os.WriteFile(moduleSource, []byte("{\"version\":2}"), 0o644); err != nil {
		t.Fatal(err)
	}
	second, err := AuthoringInputs(root, cfg, entry)
	if err != nil {
		t.Fatalf("authoring inputs after Module change: %v", err)
	}
	secondFingerprint, err := project.ComputeFingerprint(second)
	if err != nil {
		t.Fatalf("second fingerprint: %v", err)
	}
	if firstFingerprint == secondFingerprint {
		t.Fatal("changing a local Module source did not change the project fingerprint")
	}
}

func TestAuthoringInputsDiscoverConventionalModulesRoot(t *testing.T) {
	root := t.TempDir()
	entry := filepath.Join(root, "index.ts")
	if err := os.WriteFile(entry, []byte("export default {};"), 0o644); err != nil {
		t.Fatal(err)
	}
	moduleRoot := filepath.Join(root, "modules")
	if err := os.MkdirAll(moduleRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(moduleRoot, "xiron.module.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}

	inputs, err := AuthoringInputs(root, config.Config{}, entry)
	if err != nil {
		t.Fatalf("authoring inputs: %v", err)
	}
	fingerprint, err := project.ComputeFingerprint(inputs)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	if fingerprint == "" {
		t.Fatal("fingerprint is empty")
	}
	found := false
	for _, source := range inputs.Sources {
		if filepath.Clean(source) == filepath.Clean(moduleRoot) {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("conventional Module root %s missing from sources: %#v", moduleRoot, inputs.Sources)
	}
}
