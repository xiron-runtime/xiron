package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"
	"github.com/xiron-runtime/xiron/application/config"
	"github.com/xiron-runtime/xiron/application/executor"
	"github.com/xiron-runtime/xiron/application/internal/artifact"
	"github.com/xiron-runtime/xiron/application/internal/cli/command"
	"github.com/xiron-runtime/xiron/application/internal/cli/progress"
	"github.com/xiron-runtime/xiron/application/internal/ref"
	"github.com/xiron-runtime/xiron/application/internal/runtimectl"
	"github.com/xiron-runtime/xiron/application/project"
	executorrt "github.com/xiron-runtime/xiron/shared/types/executor"
)

const deprecatedAliasNotice = "xiron: `xiron executor` is deprecated; use `xiron executor`"

// These seams keep the CLI boundary testable: the archive, verification, and
// local-build operations are still the authoritative implementations, but tests
// can exercise argument parsing, formatting, and wiring without a real store.
var (
	packArchive        = executor.Pack
	verifyPackage      = executor.Verify
	buildLocalRuntimes = func(ctx context.Context, catalog *runtimectl.Catalog, opts runtimectl.BuildOptions) (*runtimectl.BuildReport, error) {
		return catalog.BuildLocal(ctx, opts)
	}
)

// splitRef parses "name@version" into (name, version). Version is optional.
func splitRef(s string) (typ, version string, err error) {
	typ, version, ok := ref.Parse(s)
	if !ok {
		return "", "", fmt.Errorf("executor name is required (e.g. %s)", command.Add)
	}
	return typ, version, nil
}

// catalogFromConfig builds the runtimectl.Catalog from the loaded config.
func catalogFromConfig(ctx context.Context) (*runtimectl.Catalog, error) {
	return catalogFromConfigObserver(ctx, nil)
}

// catalogFromConfigObserver builds the runtimectl.Catalog from the loaded
// config, attaching an observer that receives resolution/installation
// progress events (may be nil).
func catalogFromConfigObserver(ctx context.Context, observer executor.Observer) (*runtimectl.Catalog, error) {
	cfg, ok := config.FromContext(ctx)
	if !ok {
		return nil, fmt.Errorf("configuration not loaded")
	}
	return runtimectl.BuildCatalog(runtimectl.CatalogConfig{
		ExecutorsConfig: cfg.Executors,
		ProjectRoot:     cfg.ProjectDir,
		Observer:        observer,
	})
}

// New returns the canonical `xiron executor` command group. Its
// children cover local builds, archive creation and verification, and store
// inspection. Project pinning remains in the top-level `add`/`remove` commands.
func New() *cobra.Command {
	cmd := &cobra.Command{
		Use:   command.Executor,
		Short: "Build, pack, verify, and inspect executor packages",
		Long: `Build, pack, verify, and inspect executor packages.

Local runtimes are discovered from the project's configured local roots. Pack
writes a canonical release archive without downloading or publishing anything;
verify checks an archive or extracted directory before installation. Progress
and errors are written to stderr; results are written to stdout.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return cmd.Help()
		},
	}

	cmd.AddCommand(
		newListCmd(),
		newInspectCmd(),
		newBuildCmd(),
		newPackCmd(),
		newVerifyCmd(),
	)
	return cmd
}

// NewDeprecatedAlias returns the former `xiron executor` group.
// It exists only so existing scripts keep working during the rename; every
// invocation prints a deprecation notice to stderr. New scripts must use
// `xiron executor`.
func NewDeprecatedAlias() *cobra.Command {
	group := &cobra.Command{
		Use:    command.Capability,
		Short:  "Deprecated: use `xiron executor`",
		Long:   "Deprecated alias of `xiron executor`. It will be removed.",
		Hidden: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			fmt.Fprintln(cmd.ErrOrStderr(), deprecatedAliasNotice)
			return cmd.Help()
		},
	}
	runtimeCmd := &cobra.Command{
		Use:    command.ExecutorAlias,
		Short:  "Deprecated: use `xiron executor`",
		Hidden: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			fmt.Fprintln(cmd.ErrOrStderr(), deprecatedAliasNotice)
			return cmd.Help()
		},
	}
	runtimeCmd.AddCommand(
		withDeprecationNotice(newListCmd()),
		withDeprecationNotice(newInspectCmd()),
		withDeprecationNotice(newBuildCmd()),
		withDeprecationNotice(newPackCmd()),
		withDeprecationNotice(newVerifyCmd()),
	)
	group.AddCommand(runtimeCmd)
	return group
}

// withDeprecationNotice wraps a leaf command so the alias warns on stderr
// without replacing the command's own handler.
func withDeprecationNotice(cmd *cobra.Command) *cobra.Command {
	next := cmd.RunE
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		fmt.Fprintln(cmd.ErrOrStderr(), deprecatedAliasNotice)
		return next(cmd, args)
	}
	return cmd
}

// NewAddCmd returns the top-level `xiron add` command, which resolves and
// installs an executor package. A successful install is pinned into the
// project's .xiron/executors.json so the version a developer chose is
// recorded next to the project.
func NewAddCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   command.Add,
		Short: "Resolve and install an executor package",
		Long: `Resolve and install an executor package into the local store and pin it
into the project's .xiron/executors.json.

  name@version selects an exact or constrained version (e.g. github:read or
  xiron-runtime:github:read@^1.0.0). Without a version the best matching
  version is installed. The global --force flag re-fetches the package even
  when it is already installed.
`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) (err error) {
			defer func() { err = scrubError(err) }()
			ctx := cmd.Context()

			rep := progress.New(cmd.ErrOrStderr())
			defer rep.Stop()

			catalog, err := catalogFromConfigObserver(ctx, rep)
			if err != nil {
				return err
			}

			typ, version, err := splitRef(args[0])
			if err != nil {
				return err
			}

			force, _ := cmd.Flags().GetBool("force")

			var installed *executor.Installed
			if force {
				installed, err = catalog.InstallForce(ctx, typ, version, nil)
			} else {
				installed, err = catalog.Install(ctx, typ, version, nil)
			}
			if err != nil {
				return err
			}

			if err := pinInstalled(ctx, installed); err != nil {
				return err
			}

			fmt.Fprintf(cmd.OutOrStdout(), "pinned %s@%s (from %s)\n", installed.Type, installed.Version, installed.Registry)
			return nil
		},
	}
	return cmd
}

func projectArtifactOwner(projectRoot, typ string) string {
	return filepath.Clean(projectRoot) + "::" + typ
}

// pinInstalled upserts the installed executor into the project's
// .xiron/executors.json so `xiron add` records exactly what a developer
// pinned, independent of the shared artifact store.
func pinInstalled(ctx context.Context, installed *executor.Installed) error {
	cfg, ok := config.FromContext(ctx)
	if !ok {
		return fmt.Errorf("configuration not loaded")
	}
	if cfg.ProjectDir == "" {
		return nil
	}

	unlock, err := project.LockExecutorsFile(ctx, cfg.ProjectDir)
	if err != nil {
		return err
	}
	defer unlock()

	pins, err := project.LoadExecutorsFile(cfg.ProjectDir)
	if err != nil {
		return err
	}
	var previous *project.ExecutorPin
	for index := range pins.Pins {
		if pins.Pins[index].Type == installed.Type {
			copy := pins.Pins[index]
			previous = &copy
			break
		}
	}
	pin := project.ExecutorPin{
		Type: installed.Type, Version: installed.Version, Registry: installed.Registry,
		Digest: installed.Digest, ArtifactDigest: installed.ArtifactDigest,
	}

	// Publish the durable root before the lock. A failed lock write can leave
	// a conservative leaked reference, never an unrooted project dependency.
	catalog, err := catalogFromConfig(ctx)
	if err != nil {
		return err
	}
	refs, err := artifact.NewReferenceCatalog(filepath.Join(catalog.StoreDir(), ".objects", "references"))
	if err != nil {
		return err
	}
	return publishProjectPin(ctx, cfg.ProjectDir, pins, pin, previous, refs, project.SaveExecutorsFile)
}

// publishProjectPin keeps the CAS root and project lock in a safe publication
// order. A failed lock write rolls back only a newly introduced root; an old
// root is removed only after the replacement lock has been published.
func publishProjectPin(
	ctx context.Context,
	projectRoot string,
	pins project.ExecutorsFile,
	pin project.ExecutorPin,
	previous *project.ExecutorPin,
	refs *artifact.ReferenceCatalog,
	save func(string, project.ExecutorsFile) error,
) error {
	owner := projectArtifactOwner(projectRoot, pin.Type)
	newReference := pin.ArtifactDigest != "" &&
		(previous == nil || previous.ArtifactDigest != pin.ArtifactDigest)
	if pin.ArtifactDigest != "" {
		if err := refs.Register(ctx, artifact.ReferenceProjectLock, owner, pin.ArtifactDigest); err != nil {
			return fmt.Errorf("register project artifact reference: %w", err)
		}
	}
	pins.Upsert(pin)
	if err := save(projectRoot, pins); err != nil {
		publishErr := fmt.Errorf("pin executor %s@%s: %w", pin.Type, pin.Version, err)
		if newReference {
			if removeErr := refs.Remove(ctx, artifact.ReferenceProjectLock, owner, pin.ArtifactDigest); removeErr != nil {
				return errors.Join(publishErr, fmt.Errorf("roll back project artifact reference: %w", removeErr))
			}
		}
		return publishErr
	}
	if previous != nil && previous.ArtifactDigest != "" && previous.ArtifactDigest != pin.ArtifactDigest {
		if err := refs.Remove(ctx, artifact.ReferenceProjectLock, owner, previous.ArtifactDigest); err != nil {
			return fmt.Errorf("remove superseded project artifact reference: %w", err)
		}
	}
	return nil
}

func newListCmd() *cobra.Command {
	var typ string

	cmd := &cobra.Command{
		Use:          command.ExecutorList,
		Short:        "List installed executors",
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) (err error) {
			defer func() { err = scrubError(err) }()
			ctx := cmd.Context()

			catalog, err := catalogFromConfig(ctx)
			if err != nil {
				return err
			}

			installed, err := catalog.List(ctx, typ)
			if err != nil {
				return err
			}

			if len(installed) == 0 {
				fmt.Fprintln(cmd.OutOrStdout(), "no executors installed")
				return nil
			}

			printList(cmd.OutOrStdout(), installed)
			return nil
		},
	}
	cmd.Flags().StringVarP(&typ, "type", "t", "", "filter by executor type")
	return cmd
}

func newInspectCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:          command.ExecutorInspect,
		Short:        "Inspect an installed executor",
		Args:         cobra.ExactArgs(1),
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) (err error) {
			defer func() { err = scrubError(err) }()
			ctx := cmd.Context()

			catalog, err := catalogFromConfig(ctx)
			if err != nil {
				return err
			}

			typ, version, err := splitRef(args[0])
			if err != nil {
				return err
			}
			if version == "" {
				// Show the newest installed version for the type.
				list, err := catalog.List(ctx, typ)
				if err != nil {
					return err
				}
				if len(list) == 0 {
					return fmt.Errorf("executor %s is not installed", typ)
				}
				version = list[0].Version
			}

			installed, err := catalog.Inspect(ctx, typ, version)
			if err != nil {
				return err
			}

			printInspect(cmd.OutOrStdout(), installed)
			return nil
		},
	}
	return cmd
}

// newBuildCmd returns the `executor build` command. It materializes
// every local runtime through the same cached BuildLocal pipeline used by
// `xiron build`; it never builds or pins a project assembly.
func newBuildCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   command.ExecutorBuild,
		Short: "Build and install local executors",
		Long: `Run the declared build.command for local executors and install the
produced artifacts into the configured store. Unchanged inputs are reused from
the project-local .xiron cache; the global --force flag rebuilds everything.`,
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) (err error) {
			defer func() { err = scrubError(err) }()
			ctx := cmd.Context()

			cfg, ok := config.FromContext(ctx)
			if !ok {
				return fmt.Errorf("configuration not loaded")
			}
			catalog, err := catalogFromConfigObserver(ctx, nil)
			if err != nil {
				return err
			}

			rep := progress.New(cmd.ErrOrStderr())
			defer rep.Stop()

			force, _ := cmd.Flags().GetBool("force")
			maxWorkers := cfg.Dev.MaxWorkers
			if maxWorkers < 1 {
				maxWorkers = 1
			}
			_, err = buildLocalRuntimes(ctx, catalog, runtimectl.BuildOptions{
				MaxWorkers:  maxWorkers,
				Force:       force,
				ProjectRoot: cfg.ProjectDir,
				Status: func(typ, version, message string) {
					rep.Status(typ, version, scrubDiagnostics(message))
				},
			})
			return err
		},
	}
	cmd.Flags().Bool("force", false, "rebuild local executors even when inputs are unchanged")
	return cmd
}

// newPackCmd returns the `executor pack` command. The positional
// name@version selects the local source directory unless --source is given;
// --platform must be repeated for every platform declared by the release
// manifest.
func newPackCmd() *cobra.Command {
	var source string
	var platforms []string

	cmd := &cobra.Command{
		Use:   command.ExecutorPack,
		Short: "Pack a release-ready executor into a canonical archive",
		Long: `Write <name>-<version>-executor.xiron.tar.gz from a release-ready
source tree. The source tree's runtime.json must declare a checksum for every
platform artifact. Pack never downloads, installs, or publishes artifacts.`,
		Args:         cobra.ExactArgs(1),
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) (err error) {
			defer func() { err = scrubError(err) }()
			format, err := outputFormat(cmd)
			if err != nil {
				return err
			}
			typ, version, err := splitRef(args[0])
			if err != nil {
				return err
			}
			if version == "" {
				return fmt.Errorf("version is required to pack (e.g. %s@1.0.0)", typ)
			}

			sourceDir := source
			if sourceDir != "" {
				sourceDir = filepath.Clean(sourceDir)
				info, err := os.Stat(sourceDir)
				if err != nil {
					return fmt.Errorf("source directory %q: %w", sourceDir, err)
				}
				if !info.IsDir() {
					return fmt.Errorf("source %q is not a directory", sourceDir)
				}
			} else {
				sourceDir, err = resolvePackSource(cmd.Context(), typ, version)
				if err != nil {
					return err
				}
			}

			result, err := packArchive(executor.PackOptions{
				SourceDir: sourceDir,
				OutputDir: sourceDir,
				Platforms: platforms,
			})
			if err != nil {
				return fmt.Errorf("pack %s@%s: %w", typ, version, err)
			}
			return printPack(cmd.OutOrStdout(), format, result)
		},
	}
	f := cmd.Flags()
	f.StringVar(&source, "source", "", "explicit source directory (defaults to the local version directory)")
	f.StringArrayVar(&platforms, "platform", nil, "platform to include; repeat for every declared platform")
	f.String("format", "text", "Output format (json, text)")
	return cmd
}

// resolvePackSource locates the local source directory for name@version under
// the configured roots. Both name and version are validated as path segments
// before they reach the filesystem.
func resolvePackSource(ctx context.Context, typ, version string) (string, error) {
	if err := executorrt.ValidatePathSegment(version); err != nil {
		return "", fmt.Errorf("invalid version %q: %w", version, err)
	}
	rel, err := executorrt.TypePath(typ)
	if err != nil {
		return "", err
	}
	catalog, err := catalogFromConfig(ctx)
	if err != nil {
		return "", err
	}
	for _, root := range catalog.Roots() {
		dir := filepath.Join(root, filepath.FromSlash(rel), filepath.FromSlash(version))
		if _, err := os.Stat(filepath.Join(dir, executorrt.ManifestFile)); err == nil {
			return dir, nil
		}
	}
	return "", fmt.Errorf("executor %s@%s has no local source directory; pass --source", typ, version)
}

// newVerifyCmd returns the `executor verify` command. The optional
// positional digest is checked against the archive or tree digest computed by
// executor.Verify.
func newVerifyCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   command.ExecutorVerify,
		Short: "Verify a executor package",
		Long: `Validate an archive or extracted executor directory before installation.
With an expected sha256, verification fails when it does not match; without one,
the computed digest is printed.`,
		Args:         cobra.RangeArgs(1, 2),
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) (err error) {
			defer func() { err = scrubError(err) }()
			format, err := outputFormat(cmd)
			if err != nil {
				return err
			}
			expected := ""
			if len(args) == 2 {
				expected = args[1]
			}
			result, err := verifyPackage(executor.VerifyOptions{
				Path:           args[0],
				ExpectedDigest: expected,
			})
			if err != nil {
				return fmt.Errorf("verify %s: %w", args[0], err)
			}
			return printVerify(cmd.OutOrStdout(), format, result)
		},
	}
	cmd.Flags().String("format", "text", "Output format (json, text)")
	return cmd
}

// NewRemoveCmd returns the top-level `xiron remove` command, which removes an
// installed executor package.
func NewRemoveCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   command.Remove,
		Short: "Remove an installed executor",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) (err error) {
			defer func() { err = scrubError(err) }()
			ctx := cmd.Context()

			catalog, err := catalogFromConfig(ctx)
			if err != nil {
				return err
			}

			typ, version, err := splitRef(args[0])
			if err != nil {
				return err
			}
			if version == "" {
				return fmt.Errorf("version is required to remove (e.g. %s@%s)", typ, "1.2.0")
			}

			if err := catalog.Remove(ctx, typ, version); err != nil {
				return err
			}

			fmt.Fprintf(cmd.OutOrStdout(), "removed %s@%s\n", typ, version)
			return nil
		},
	}
	return cmd
}

// outputFormat reads the single format flag shared by pack and verify. Text is
// the default so human-facing output stays unchanged for existing scripts.
func outputFormat(cmd *cobra.Command) (string, error) {
	format, _ := cmd.Flags().GetString("format")
	switch format {
	case "json", "text":
		return format, nil
	default:
		return "", fmt.Errorf("invalid --format %q: use json or text", format)
	}
}

// jsonOutput writes one structured result to stdout. Errors are returned so
// the caller can scrub them before they reach the uniform stderr error surface.
func jsonOutput(w io.Writer, value any) error {
	return json.NewEncoder(w).Encode(value)
}
