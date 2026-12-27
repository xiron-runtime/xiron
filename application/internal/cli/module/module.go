// Package module implements project Module package commands.
package module

import (
	"fmt"
	"os"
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
			if len(registryRoots) == 0 {
				return fmt.Errorf("at least one --registry name=path is required for offline lockfile restoration")
			}
			if lockPath == "" {
				lockPath = filepath.Join(cfg.ProjectDir, modulelock.FileName)
			} else if !filepath.IsAbs(lockPath) {
				lockPath = filepath.Join(cfg.ProjectDir, lockPath)
			}
			lock, err := modulelock.ReadFile(lockPath)
			if err != nil {
				return fmt.Errorf("read Module lockfile: %w", err)
			}
			registries := make([]*modulelock.LocalRegistry, 0, len(registryRoots))
			for _, value := range registryRoots {
				name, root, found := strings.Cut(value, "=")
				if !found || strings.TrimSpace(name) == "" || strings.TrimSpace(root) == "" {
					return fmt.Errorf("invalid --registry %q: expected name=path", value)
				}
				registry, err := modulelock.NewLocalRegistry(name, root)
				if err != nil {
					return fmt.Errorf("configure Module registry %q: %w", name, err)
				}
				registries = append(registries, registry)
			}
			stateRoot := config.ProjectStateDir(cfg.ProjectDir)
			installed, err := modulelock.InstallLockedFromLocalRegistries(cmd.Context(), lock, modulelock.InstallOptions{
				CASRoot: filepath.Join(stateRoot, "module-cache"),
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

var _ = os.PathSeparator
