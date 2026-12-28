package utils

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/xiron-runtime/xiron/application/config"
	"github.com/xiron-runtime/xiron/application/executor"
	"github.com/xiron-runtime/xiron/application/language"
	"github.com/xiron-runtime/xiron/application/project"
	executorrt "github.com/xiron-runtime/xiron/shared/types/executor"
)

// AuthoringInputs assembles an Assembly's authoring inputs for a build
// fingerprint: the effective config file, the Assembly entry source, and every
// project-owned source tree (capabilities/, implicit executor root, configured
// localRoots, fileassembly-backed local registries).
//
// entry is the Assembly's source file; an empty value resolves to the
// language default for cfg.Lang. The shared project sources are common to every
// Assembly, so changing one Assembly's entry changes only that Assembly's
// fingerprint.
//
// Only inputs that exist participate; a pristine project with no capabilities/
// directory and no executor roots fingerprints its config and entry alone.
// Local executor declared build outputs (runtime.json artifact.path) are
// excluded so in-place builds never churn the fingerprint.
func AuthoringInputs(root string, cfg config.Config, entry string) (project.FingerprintInputs, error) {
	in := project.FingerprintInputs{
		ConfigFile: cfg.ConfigFile,
	}

	if entry == "" {
		lang, err := language.Resolve("", cfg.Lang, root)
		if err != nil {
			return in, err
		}
		entry = lang.DefaultEntry()
	}
	if !filepath.IsAbs(entry) {
		entry = filepath.Join(root, entry)
	}
	in.Entry = entry

	localRoots := []string{}
	if dirExists(filepath.Join(root, filepath.FromSlash(project.ImplicitExecutorRoot))) {
		localRoots = append(localRoots, filepath.Join(root, filepath.FromSlash(project.ImplicitExecutorRoot)))
	}
	localRoots = append(localRoots, cfg.Executors.LocalRoots...)

	// Local registries with a fileassembly URL are authoring inputs too.
	for _, reg := range cfg.Executors.Registries {
		if reg.Name != "local" || reg.URL == "" || reg.URL == "local://" {
			continue
		}
		if dirExists(reg.URL) {
			localRoots = append(localRoots, reg.URL)
		}
	}

	excluded, err := executorBuildOutputs(localRoots)
	if err != nil {
		return in, err
	}
	in.Exclude = excluded

	for _, r := range localRoots {
		in.Sources = append(in.Sources, r)
	}

	capabilitiesDir := filepath.Join(root, "capabilities")
	if dirExists(capabilitiesDir) {
		in.Sources = append(in.Sources, capabilitiesDir)
	}

	// Module source trees are project authoring inputs just like capabilities
	// and local Executors. The conventional ./modules root is implicit; extra
	// roots are resolved by the config loader. Including them in the fingerprint
	// prevents a changed local Module from reusing a stale project build record.
	moduleRoots := make([]string, 0, len(cfg.Modules.LocalModules)+1)
	conventionalModules := filepath.Join(root, "modules")
	if dirExists(conventionalModules) {
		moduleRoots = append(moduleRoots, conventionalModules)
	}
	moduleRoots = append(moduleRoots, cfg.Modules.LocalModules...)
	seenModuleRoots := make(map[string]struct{}, len(moduleRoots))
	for _, moduleRoot := range moduleRoots {
		abs, err := filepath.Abs(moduleRoot)
		if err != nil {
			return in, fmt.Errorf("resolve local Module root %s: %w", moduleRoot, err)
		}
		abs = filepath.Clean(abs)
		if _, exists := seenModuleRoots[abs]; exists {
			continue
		}
		seenModuleRoots[abs] = struct{}{}
		info, err := os.Stat(abs)
		if err != nil {
			return in, fmt.Errorf("inspect local Module root %s: %w", abs, err)
		}
		if !info.IsDir() {
			return in, fmt.Errorf("local Module root %s is not a directory", abs)
		}
		in.Sources = append(in.Sources, abs)
	}

	return in, nil
}

// executorBuildOutputs returns every artifact a local executor build command is
// declared to produce (runtime.json artifact.path under the given roots).
// These are build outputs, not authoring inputs, so they must not participate
// in the fingerprint.
func executorBuildOutputs(roots []string) ([]string, error) {
	var out []string
	for _, root := range roots {
		err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() || info.Name() != executorrt.ManifestFile {
				return nil
			}
			data, readErr := os.ReadFile(path)
			if readErr != nil {
				return fmt.Errorf("read %s: %w", path, readErr)
			}
			m, parseErr := executor.ParseManifest(data)
			if parseErr != nil {
				return fmt.Errorf("parse %s: %w", path, parseErr)
			}
			if m == nil || m.Artifact == nil || m.Artifact.Path == "" {
				return nil
			}
			abs := filepath.Clean(filepath.Join(filepath.Dir(path), filepath.FromSlash(m.Artifact.Path)))
			out = append(out, abs)
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("scan executor outputs in %s: %w", root, err)
		}
	}
	return out, nil
}

func dirExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}
