package config

import (
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/Masterminds/semver/v3"
)

// ModulesConfig declares project Module dependencies and local source roots.
// Immutable package selections are recorded separately in xiron.modules.lock.
type ModulesConfig struct {
	Dependencies map[string]string `yaml:"dependencies,omitempty" mapstructure:"dependencies"`
	LocalModules []string          `yaml:"localModules,omitempty" mapstructure:"localModules"`
	Registries   []ModuleRegistry   `yaml:"registries,omitempty" mapstructure:"registries"`
}

type ModuleRegistry struct {
	Name string `yaml:"name" mapstructure:"name"`
	Path string `yaml:"path" mapstructure:"path"`
}

var projectModuleIDPattern = regexp.MustCompile("^@[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?/[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?$")

func validateModulesConfig(cfg *Config) error {
	ids := make([]string, 0, len(cfg.Modules.Dependencies))
	for id := range cfg.Modules.Dependencies {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if !projectModuleIDPattern.MatchString(id) {
			return fmt.Errorf("modules.dependencies: invalid Module ID %q; expected @scope/name", id)
		}
		constraint := strings.TrimSpace(cfg.Modules.Dependencies[id])
		if constraint == "" {
			return fmt.Errorf("modules.dependencies[%q]: an explicit SemVer constraint is required", id)
		}
		if _, err := semver.NewConstraint(constraint); err != nil {
			return fmt.Errorf("modules.dependencies[%q]: invalid SemVer constraint %q: %w", id, constraint, err)
		}
	}
	registryNames := make(map[string]struct{}, len(cfg.Modules.Registries))
	for i, registry := range cfg.Modules.Registries {
		name := strings.TrimSpace(registry.Name)
		if name == "" || strings.ContainsAny(name, "/\\") {
			return fmt.Errorf("modules.registries[%d].name: expected a non-empty registry name", i)
		}
		if strings.TrimSpace(registry.Path) == "" {
			return fmt.Errorf("modules.registries[%d].path: path must not be empty", i)
		}
		if _, exists := registryNames[name]; exists {
			return fmt.Errorf("modules.registries[%d]: duplicate registry name %q", i, name)
		}
		registryNames[name] = struct{}{}
	}
	seen := make(map[string]struct{}, len(cfg.Modules.LocalModules))
	for i, root := range cfg.Modules.LocalModules {
		if strings.TrimSpace(root) == "" {
			return fmt.Errorf("modules.localModules[%d]: path must not be empty", i)
		}
		clean := filepath.Clean(root)
		if _, exists := seen[clean]; exists {
			return fmt.Errorf("modules.localModules[%d]: duplicate local Module root %q", i, root)
		}
		seen[clean] = struct{}{}
	}
	return nil
}
