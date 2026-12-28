// Package module implements project Module package commands.
package module

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
	"github.com/xiron-runtime/xiron/application/config"
	"github.com/xiron-runtime/xiron/application/modulelock"
)

func New() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "module",
		Short: "Manage project Modules",
	}
	cmd.AddCommand(newInstallCommand())
	return cmd
}

func newInstallCommand() *cobra.Command {
	var registryRoots []string
	var lockPath string
	cmd := &cobra.Command{
		Use:   "install",
		Short: "Restore the exact Modules recorded in the project lockfile",
		Long:  "Install locked Module versions from configured local package registries without resolving or upgrading dependencies.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, ok := config.FromContext(cmd.Context())
			if !ok {
				return fmt.Errorf("configuration not loaded")
			}
			if cfg.ConfigFile == "" {
				return fmt.Errorf("Module installation requires an Xiron project; run `xiron init` first")
			}
			lockPath = projectLockPath(cfg.ProjectDir, lockPath)
			lock, err := modulelock.ReadFile(lockPath)
			if err != nil {
				return fmt.Errorf("read Module lockfile: %w", err)
			}
			if len(lock.Modules) == 0 {
				fmt.Fprintln(cmd.OutOrStdout(), "restored 0 locked Modules")
				return nil
			}
			registryDefinitions, err := mergeRegistryDefinitions(cfg.Modules.Registries, registryRoots)
			if err != nil {
				return err
			}
			if len(registryDefinitions) == 0 {
				return fmt.Errorf("no Module registries configured; add modules.registries to project config or pass --registry name=path")
			}
			registries := make([]*modulelock.LocalRegistry, 0, len(registryDefinitions))
			for _, definition := range registryDefinitions {
				registry, err := modulelock.NewLocalRegistry(definition.Name, config.Expand(definition.Path, cfg.ProjectDir))
				if err != nil {
					return fmt.Errorf("configure Module registry %q: %w", definition.Name, err)
				}
				registries = append(registries, registry)
			}
			stateRoot := config.ProjectStateDir(cfg.ProjectDir)
			installed, err := modulelock.InstallLockedFromLocalRegistries(cmd.Context(), lock, modulelock.InstallOptions{
				CASRoot:     filepath.Join(stateRoot, "module-cache"),
				InstallRoot: filepath.Join(stateRoot, "modules"),
			}, registries...)
			if err != nil {
				return err
			}
			for _, item := range installed {
				status := "installed"
				if item.Reused {
					status = "verified"
				}
				fmt.Fprintf(cmd.OutOrStdout(), "%s %s@%s\n", status, item.ID, item.Version)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "restored %d locked Modules\n", len(installed))
			return nil
		},
	}
	cmd.Flags().StringSliceVar(&registryRoots, "registry", nil, "local Module registry root as name=path (repeatable)")
	cmd.Flags().StringVar(&lockPath, "lock", "", "lockfile path (default: project xiron.modules.lock)")
	return cmd
}

// Keep the path helper local to this package so CLI tests can exercise path
// normalization without invoking the installer.
func projectLockPath(projectRoot, configured string) string {
	if configured == "" {
		return filepath.Join(projectRoot, modulelock.FileName)
	}
	if filepath.IsAbs(configured) {
		return configured
	}
	return filepath.Join(projectRoot, configured)
}

// mergeRegistryDefinitions starts with project-configured registries and lets
// explicit CLI values override a registry with the same name. This keeps the
// normal install path configuration-driven while retaining an escape hatch
// for one-off offline restore locations.
func mergeRegistryDefinitions(configured []config.ModuleRegistry, overrides []string) ([]config.ModuleRegistry, error) {
	definitions := make([]config.ModuleRegistry, 0, len(configured)+len(overrides))
	indices := make(map[string]int, len(configured)+len(overrides))
	for _, item := range configured {
		name := strings.TrimSpace(item.Name)
		path := strings.TrimSpace(item.Path)
		if name == "" || path == "" {
			return nil, fmt.Errorf("configured Module registry must have a name and path")
		}
		if _, exists := indices[name]; exists {
			return nil, fmt.Errorf("duplicate configured Module registry %q", name)
		}
		indices[name] = len(definitions)
		definitions = append(definitions, config.ModuleRegistry{Name: name, Path: path})
	}
	overridden := make(map[string]struct{}, len(overrides))
	for _, value := range overrides {
		name, path, found := strings.Cut(value, "=")
		name, path = strings.TrimSpace(name), strings.TrimSpace(path)
		if !found || name == "" || path == "" {
			return nil, fmt.Errorf("invalid --registry %q: expected name=path", value)
		}
		if _, exists := overridden[name]; exists {
			return nil, fmt.Errorf("duplicate --registry override %q", name)
		}
		overridden[name] = struct{}{}
		if index, exists := indices[name]; exists {
			definitions[index].Path = path
			continue
		}
		indices[name] = len(definitions)
		definitions = append(definitions, config.ModuleRegistry{Name: name, Path: path})
	}
	return definitions, nil
}
