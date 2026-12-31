// Package build implements `xiron build`, the single command that takes a
// project from source to registered, runnable Assemblies:
//
//	project source (TypeScript or YAML)
//	    → languages.Build          → .xiron/assemblies/<name>/manifest.json  (per Assembly)
//	    → catalog.BuildLocal       → installed local executors (immutable store)
//	    → compiler.Compile         → core.Assembly
//	    → resolve + freeze         → locked executor set
//	    → freeze providers         → locked provider identities (store-only)
//	    → register                 → Xiron Engine
//	    → project.SaveBuildRecord  → .xiron/builds/<fingerprint>/build.json
//
// A project may declare several Assemblies. Each is compiled, registered, and
// persisted independently under its own identity while the project keeps one
// immutable build record referencing all of them. `xiron run` and future
// commands read that record to address a registered Assembly and to select the
// default one. `xiron register` is a deprecated alias of this command.
package build

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"
	"github.com/xiron-runtime/xiron/application/build"
	"github.com/xiron-runtime/xiron/application/client"
	"github.com/xiron-runtime/xiron/application/compiler"
	"github.com/xiron-runtime/xiron/application/compiler/manifest"
	"github.com/xiron-runtime/xiron/application/config"
	"github.com/xiron-runtime/xiron/application/executor"
	"github.com/xiron-runtime/xiron/application/internal/cli/bootstrap"
	"github.com/xiron-runtime/xiron/application/internal/cli/command"
	"github.com/xiron-runtime/xiron/application/internal/cli/progress"
	"github.com/xiron-runtime/xiron/application/internal/cli/utils"
	"github.com/xiron-runtime/xiron/application/internal/providerctl"
	"github.com/xiron-runtime/xiron/application/internal/runtimectl"
	"github.com/xiron-runtime/xiron/application/language"
	"github.com/xiron-runtime/xiron/application/modulelock"
	"github.com/xiron-runtime/xiron/application/project"
	"github.com/xiron-runtime/xiron/application/provider"
	"github.com/xiron-runtime/xiron/shared/types/core"
	executorrt "github.com/xiron-runtime/xiron/shared/types/executor"
	"github.com/xiron-runtime/xiron/shared/types/protocol"
	providertypes "github.com/xiron-runtime/xiron/shared/types/provider"
)

// Options carries the command-line surface of `xiron build`. The deprecated
// `register` alias and `xiron run --build` both funnel through Options.
type Options struct {
	// Verbose toggles project-build verbose output.
	Verbose bool

	// Force rebuilds local executors even when their cached inputs
	// are unchanged and replaces registered Assemblies even when one exists.
	Force bool

	// Lang overrides the project authoring language. Empty resolves from the
	// effective configuration and the project layout.
	Lang string

	// Root is the honored project root. Empty uses the current directory.
	Root string

	// Assembly selects one declared Assembly to (re)build. Empty builds every
	// declared Assembly.
	Assembly string
}

// New returns the `xiron build` command. It takes a project from source to
// registered, runnable Assemblies: build each declared Assembly to its
// canonical manifest, build and install any local executors, resolve
// and freeze each Assembly's executor set, and register it with
// Xiron Engine The outcome is persisted in an immutable build record under
// .xiron/builds, which `xiron run` uses to address a registered Assembly.
func New() *cobra.Command {
	cmd := &cobra.Command{
		Use:   command.Build,
		Short: "Build the project and register its Assemblies with the Xiron runtime.",
		Long: "Build every declared Assembly for the given authoring language, compile each " +
			"manifest to a core.Assembly, build and install any local executors, " +
			"resolve and freeze each Assembly's exact executor set, and register the " +
			"compiled Assemblies with the Xiron runtime. Unchanged local executor " +
			"inputs are reused from the project-local .xiron cache; --force rebuilds them and " +
			"replaces registered Assemblies. The outcome is persisted in .xiron/builds, which " +
			"`xiron run` uses to address a registered Assembly.",
		RunE: Handler,
	}

	f := cmd.Flags()
	f.StringP("lang", "l", "", "project authoring language (yaml, yml, typescript, ts)")
	f.StringP("root", "r", "", "project root (defaults to the current directory)")
	f.StringP("assembly", "a", "", "build only the named Assembly (default: all declared Assemblies)")
	f.Bool("force", false, "rebuild local executors and replace registered Assemblies even when inputs are unchanged")

	return cmd
}

// Handler is the shared `xiron build` implementation. The deprecated
// `xiron register` alias forwards to it.
func Handler(cmd *cobra.Command, args []string) error {
	verbose, _ := cmd.Flags().GetBool("verbose")
	force, _ := cmd.Flags().GetBool("force")
	langFlag, _ := cmd.Flags().GetString("lang")
	rootFlag, _ := cmd.Flags().GetString("root")
	assemblyFlag, _ := cmd.Flags().GetString("assembly")

	return ExecuteWith(cmd, Options{
		Verbose:  verbose,
		Force:    force,
		Lang:     langFlag,
		Root:     rootFlag,
		Assembly: assemblyFlag,
	})
}

// ExecuteWith runs the full build pipeline against the effective configuration
// on ctx. It is the shared implementation used by `xiron build`, the
// deprecated `xiron register` alias, and `xiron run --build`.
func ExecuteWith(cmd *cobra.Command, opts Options) error {
	ctx := cmd.Context()

	cfg, ok := config.FromContext(ctx)
	if !ok {
		return fmt.Errorf("configuration not loaded")
	}

	root, err := utils.ResolveRoot(opts.Root)
	if err != nil {
		return err
	}

	lang, err := language.Resolve(opts.Lang, cfg.Lang, root)
	if err != nil {
		return err
	}

	// Progress output lives on stderr so stdout stays reserved for the
	// registration records printed at the end.
	rep := progress.New(cmd.ErrOrStderr())
	defer rep.Stop()

	declarations := cfg.EffectiveAssemblies()
	if len(declarations) == 0 {
		return fmt.Errorf("project declares no Assemblies: add an `assemblies` list to xiron.config.*")
	}

	// Resolve and validate every declared entry path before building anything,
	// so an invalid path is reported up front rather than after partial work.
	entries := make([]string, len(declarations))
	for i, decl := range declarations {
		entry, err := resolveAssemblyEntry(root, lang, decl.Entry)
		if err != nil {
			return fmt.Errorf("assembly %q: %w", decl.Name, err)
		}
		entries[i] = entry
	}

	if opts.Assembly != "" {
		if _, ok := findDeclaration(declarations, opts.Assembly); !ok {
			return fmt.Errorf("no Assembly named %q is declared by the project", opts.Assembly)
		}
	}

	if err := restoreLockedModules(ctx, root, cfg); err != nil {
		return err
	}

	// Build and install any local executors declared by the project
	// before resolution, so resolveFrozenExecutors operates on current
	// artifacts. Local executors are shared across Assemblies.
	maxWorkers := cfg.Dev.MaxWorkers
	if maxWorkers < 1 {
		maxWorkers = 1
	}
	if err := buildLocalExecutors(ctx, cfg, root, opts.Force, maxWorkers, rep); err != nil {
		return err
	}

	// Carry forward unrelated Assemblies when a single Assembly is selected.
	var previous *project.BuildRecord
	if fp, err := project.LoadCurrentPointer(root); err == nil {
		var rec project.BuildRecord
		if err := project.LoadBuildRecord(root, fp, &rec); err == nil {
			previous = &rec
		}
	}

	// One runtime client serves every registration in this build.
	c, cleanup, err := bootstrap.SetupClient(ctx, bootstrap.Options{Config: cfg})
	if err != nil {
		return err
	}
	defer cleanup()

	builds := make([]project.AssemblyBuild, 0, len(declarations))
	for i, decl := range declarations {
		entry := entries[i]

		inputs, err := utils.AuthoringInputs(root, cfg, entry)
		if err != nil {
			return err
		}
		fingerprint, err := project.ComputeFingerprint(inputs)
		if err != nil {
			return fmt.Errorf("fingerprint assembly %q: %w", decl.Name, err)
		}

		selected := opts.Assembly == "" || opts.Assembly == decl.Name
		if !selected {
			// A selective build never rebuilds an unrelated Assembly; it
			// carries the previously built entry forward unchanged. With no
			// prior build to reuse it falls through and builds it, so the
			// record stays complete even though it was not explicitly selected.
			if prev, ok := carryForward(previous, decl.Name); ok {
				builds = append(builds, prev)
				continue
			}
		}

		m, err := build.BuildAssembly(ctx, lang, build.Options{
			Root:      root,
			Entry:     entry,
			Name:      decl.Name,
			Version:   cfg.Version,
			Variables: cfg.Variables,
			Verbose:   opts.Verbose,
			Out:       cmd.ErrOrStderr(),
		})
		if err != nil {
			return fmt.Errorf("build assembly %q: %w", decl.Name, err)
		}

		if err := manifest.SaveAssembly(root, decl.Name, m); err != nil {
			return fmt.Errorf("persist assembly %q manifest: %w", decl.Name, err)
		}

		// A rebuild without local sources must resolve from the artifacts frozen
		// by the current build record. An explicit --force rebuild asks for fresh
		// resolution instead, so it never reuses those pins.
		var priorFrozen []executorrt.ResolvedExecutor
		if !opts.Force && previous != nil {
			if prior, ok := previous.FindAssembly(decl.Name); ok {
				priorFrozen = prior.Executors
			}
		}
		result, resolved, providers, err := register(ctx, c, cfg, m, opts.Force, priorFrozen)
		if err != nil {
			return fmt.Errorf("register assembly %q: %w", decl.Name, err)
		}

		builds = append(builds, project.AssemblyBuild{
			Name:         decl.Name,
			ManifestPath: relativeManifestPath(decl.Name),
			Fingerprint:  fingerprint,
			Key:          result.Key,
			Executors:    resolved,
			Providers:    providers,
		})
	}

	projectFingerprint, err := projectFingerprint(root, cfg, entries)
	if err != nil {
		return err
	}

	return saveBuildRecord(root, projectFingerprint, builds)
}

// resolveAssemblyEntry resolves an Assembly entry to an absolute path and
// verifies it exists. An empty entry resolves to the language default.
func resolveAssemblyEntry(root string, lang language.Language, entry string) (string, error) {
	if entry == "" {
		entry = lang.DefaultEntry()
	}
	if !filepath.IsAbs(entry) {
		entry = filepath.Join(root, entry)
	}
	entry = filepath.Clean(entry)
	if _, err := os.Stat(entry); err != nil {
		return "", fmt.Errorf("entry %s: %w", entry, err)
	}
	return entry, nil
}

// carryForward returns the previously built entry for an Assembly that a
// selective build did not rebuild, so its manifest, frozen executor
// set, and identity are preserved byte-for-byte. ok is false when there is no
// prior build to reuse, in which case the Assembly must be built so the new
// project build record remains complete.
func carryForward(previous *project.BuildRecord, name string) (project.AssemblyBuild, bool) {
	if previous == nil {
		return project.AssemblyBuild{}, false
	}
	return previous.FindAssembly(name)
}

// findDeclaration returns the declaration with the given name.
func findDeclaration(declarations []config.AssemblyDeclaration, name string) (config.AssemblyDeclaration, bool) {
	for _, d := range declarations {
		if d.Name == name {
			return d, true
		}
	}
	return config.AssemblyDeclaration{}, false
}

// relativeManifestPath returns the project-relative manifest path recorded in a
// build entry.
func relativeManifestPath(name string) string {
	return filepath.ToSlash(filepath.Join(manifest.ManifestDir, manifest.AssembliesDir, name, manifest.ManifestFile))
}

// projectFingerprint hashes the whole project's authoring inputs: the config,
// every Assembly entry, and the shared project sources.
func projectFingerprint(root string, cfg config.Config, entries []string) (string, error) {
	if len(entries) == 0 {
		return "", fmt.Errorf("no Assembly entries to fingerprint")
	}
	inputs, err := utils.AuthoringInputs(root, cfg, entries[0])
	if err != nil {
		return "", err
	}
	inputs.Sources = append(inputs.Sources, entries[1:]...)
	fingerprint, err := project.ComputeFingerprint(inputs)
	if err != nil {
		return "", fmt.Errorf("fingerprint project inputs: %w", err)
	}
	return fingerprint, nil
}

// buildLocalExecutors materializes every local executor under the project's
// local roots into the immutable store. Unchanged build inputs are reused from the
// project-local .xiron cache; changed inputs and --force rerun build.command and
// reinstall. A local executor with neither a payload nor a build command is a
// hard error.
func buildLocalExecutors(ctx context.Context, cfg config.Config, root string, force bool, maxWorkers int, rep *progress.Reporter) error {
	// BuildLocal renders through its Status callback (one line per executor
	// decision) so the shared Installer observer is not attached here; the
	// observer is reserved for the registry-resolution step, which would
	// otherwise double-report every local install.
	catalog, err := runtimectl.BuildCatalog(runtimectl.CatalogConfig{
		ExecutorsConfig: cfg.Executors,
		ProjectRoot:     root,
	})
	if err != nil {
		return fmt.Errorf("build executor catalog: %w", err)
	}

	if _, err := catalog.BuildLocal(ctx, runtimectl.BuildOptions{
		MaxWorkers:  maxWorkers,
		Force:       force,
		ProjectRoot: root,
		Status:      rep.Status,
	}); err != nil {
		return fmt.Errorf("build local executors: %w", err)
	}
	return nil
}

// saveBuildRecord persists the build outcome together with the project
// fingerprint that produced it. The record is written immutably to
// .xiron/builds/<fingerprint>/build.json and the current pointer is updated
// atomically to point to the new build.
func saveBuildRecord(root, fingerprint string, assemblies []project.AssemblyBuild) error {
	record := project.BuildRecord{
		Fingerprint: fingerprint,
		BuiltAt:     time.Now().UTC(),
		Assemblies:  assemblies,
	}
	if err := project.SaveBuildRecordAndSetCurrent(root, fingerprint, record); err != nil {
		return fmt.Errorf("publish build record and current pointer: %w", err)
	}
	return nil
}

// register compiles one Assembly manifest, resolves and freezes its capability
// runtime set and provider identities, and registers it with the Xiron runtime
// through the shared client. It returns the registration response, the frozen
// executor set, and the frozen provider set used to serve
// executions.
func register(ctx context.Context, c *client.Client, cfg config.Config, m *manifest.Assembly, force bool, priorFrozen []executorrt.ResolvedExecutor) (*protocol.RegisterResponse, []executorrt.ResolvedExecutor, []providertypes.ResolvedProvider, error) {
	// Compile the manifest into the runtime core.Assembly representation.
	comp := compiler.New()
	sys, err := comp.Compile(m)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("compile manifest: %w", err)
	}

	// Compute the instance key from the manifest + compiled assembly. The execution
	// environment comes from the effective config, not the manifest.
	key, err := comp.InstanceKey(m, cfg.Runtime.Execution.Mode)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("compute instance key: %w", err)
	}

	configs := buildExecutionConfigurations(cfg, m)

	// Resolve the executor requirements declared by capabilities and freeze the
	// exact dependency set into the register payload, so Xiron Engine can launch
	// Instances without resolving or installing anything itself.
	resolved, err := resolveFrozenExecutors(ctx, cfg, configs.ExecutorRequirements, priorFrozen, nil)
	if err != nil {
		return nil, nil, nil, err
	}
	configs.ResolvedExecutors = resolved

	// Freeze the provider identities hosting the frozen executors'
	// runtime kinds. This is strictly store-only: a normal build never
	// downloads, installs, or silently updates a provider.
	providers, err := freezeProviders(ctx, cfg, resolved)
	if err != nil {
		return nil, nil, nil, err
	}
	configs.ResolvedProviders = providers

	request := protocol.RegisterRequest{
		Key:                     key,
		Assembly:                *sys,
		ExecutionConfigurations: configs,
		Force:                   force,
	}

	result, err := c.Register(ctx, request)
	if err != nil {
		return nil, nil, nil, err
	}

	printRegistration(result)

	return &result, resolved, providers, nil
}

// printRegistration writes the registration record (assembly, version, frozen
// hash, environment) to stdout.
func printRegistration(result protocol.RegisterResponse) {
	line := fmt.Sprintf("%s@%s#%s:%s", result.Key.AssemblyID, result.Key.Version, result.Key.Hash, result.Key.Env)
	if result.Status != "" {
		line += fmt.Sprintf(" (%s)", result.Status)
	}
	fmt.Println(line)
	if result.Status == protocol.RegisterStatusReplaced {
		fmt.Fprintln(os.Stderr, "warning: this version was already registered with a different artifact; the previous artifact is retained for unfinished executions")
	}
}

// buildExecutionConfigurations assembles the Xiron Engine payload from the
// effective configuration and the compiled manifest. The configuration, not
// the manifest, is the single source of truth for registries, runtime,
// storage, and inspector settings; the manifest contributes the executor
// requirements indexed from its capabilities.
func buildExecutionConfigurations(cfg config.Config, m *manifest.Assembly) compiler.ExecutionConfigurations {
	registries := make([]manifest.ExecutorRegistry, 0, len(cfg.Executors.Registries))
	for _, reg := range cfg.Executors.Registries {
		registries = append(registries, manifest.ExecutorRegistry{
			Name: reg.Name,
			URL:  reg.URL,
		})
	}

	return compiler.ExecutionConfigurations{
		ExecutorRegistries:   registries,
		ExecutorRequirements: compiler.ExecutorRequirements(m.Capabilities),
		Runtime: manifest.RuntimeConfig{
			Execution: manifest.RuntimeExecutionConfig{
				Mode:    cfg.Runtime.Execution.Mode,
				Timeout: cfg.Runtime.Execution.Timeout,
			},
			Workers: manifest.WorkerConfig{
				Min: cfg.Runtime.Workers.Min,
				Max: cfg.Runtime.Workers.Max,
			},
		},
		Storage: manifest.StorageConfig{
			Provider:  cfg.Storage.Provider,
			Directory: cfg.Storage.Directory,
		},
		Inspector: manifest.InspectorConfig{
			Enabled: cfg.Inspector.Enabled,
			Address: cfg.Inspector.Address,
		},
	}
}

// resolveFrozenExecutors resolves each executor requirement through the wired
// catalog and freezes the results into the wire format persisted in a
// Deployment. priorFrozen is the exact set recorded by the current build; it is
// consulted only when a floating requirement can no longer reach the registry
// that supplied the frozen artifact.
func resolveFrozenExecutors(ctx context.Context, cfg config.Config, requirements []manifest.ExecutorRequirement, priorFrozen []executorrt.ResolvedExecutor, observer executor.Observer) ([]executorrt.ResolvedExecutor, error) {
	if len(requirements) == 0 {
		return nil, nil
	}

	catalog, err := runtimectl.BuildCatalog(runtimectl.CatalogConfig{
		ExecutorsConfig: cfg.Executors,
		ProjectRoot:     cfg.ProjectDir,
		Observer:        observer,
	})
	if err != nil {
		return nil, fmt.Errorf("build executor catalog: %w", err)
	}

	priorVersions := make(map[string]executorrt.ResolvedExecutor, len(priorFrozen))
	for _, frozen := range priorFrozen {
		priorVersions[frozen.Type] = frozen
	}

	executorReqs := make([]executor.Requirement, 0, len(requirements))
	for _, req := range requirements {
		runtimeType := core.ExecutorType(req.Name)

		// A reference to a built-in that does not exist is a mistake in the
		// assembly. It is reported here, where the author can see it, rather
		// than being sent to the package resolver.
		if err := core.UnknownBuiltinError(runtimeType); err != nil {
			return nil, err
		}

		// Built-in executors (xiron:core:*) run in-process inside
		// Xiron Engine and the legacy bare core names too; there is nothing to
		// resolve or install for them.
		if core.IsCoreRuntimeType(runtimeType) {
			continue
		}
		var registries []string
		if req.Registry != "" {
			registries = []string{req.Registry}
		}
		runtimeReq := catalog.Require(req.Name, req.Version, registries)
		if pinned := pinnedFrozenVersion(runtimeReq, catalog, priorVersions); pinned != "" {
			runtimeReq.Version = pinned
		}
		executorReqs = append(executorReqs, runtimeReq)
	}

	env, err := catalog.Resolve(ctx, executorReqs)
	if err != nil {
		return nil, fmt.Errorf("resolve executors: %w", err)
	}

	// Record what the author asked for, not the version pinned from the build
	// record, so the frozen dependency keeps its original floating constraint.
	requested := make(map[string]string, len(requirements))
	for _, req := range requirements {
		requested[req.Name] = req.Version
	}

	frozen := make([]executorrt.ResolvedExecutor, 0, len(env.Executors))
	for _, installed := range env.Executors {
		frozen = append(frozen, *installed.Frozen(requested[installed.Type]))
	}
	return frozen, nil
}

// pinnedFrozenVersion returns the exact version from the current build record
// when a floating requirement's supplying registry is no longer wired. A frozen
// build can then resolve its already-installed artifact without local sources.
// Available registries still decide the version, and a registry that never
// supplied a frozen artifact still fails with the resolver's clear error.
func pinnedFrozenVersion(req executor.Requirement, catalog *runtimectl.Catalog, prior map[string]executorrt.ResolvedExecutor) string {
	if req.Version != "" || len(req.Registries) == 0 {
		return ""
	}
	frozen, ok := prior[req.Type]
	if !ok || frozen.ResolvedVersion == "" || frozen.Registry == "" {
		return ""
	}
	supplierRequested := false
	for _, name := range req.Registries {
		if name == frozen.Registry {
			supplierRequested = true
		}
		if _, wired := catalog.Registry.Get(name); wired {
			return ""
		}
	}
	if !supplierRequested {
		return ""
	}
	return frozen.ResolvedVersion
}

// freezeProviders maps the frozen executor set's runtime kinds to
// their installed provider identities and freezes them for the register
// payload and the build record.
//
// Freezing is strictly store-only: providers are resolved against the
// installed host store and never downloaded, installed, or silently updated
// during a normal build. A kind with no installed host fails with an
// actionable error naming the development bootstrap and install commands.
// Assemblies that use only in-process built-in executors freeze no
// providers at all.
func freezeProviders(ctx context.Context, cfg config.Config, resolved []executorrt.ResolvedExecutor) ([]providertypes.ResolvedProvider, error) {
	kinds := make([]string, 0, len(resolved))
	for _, cr := range resolved {
		kinds = append(kinds, cr.Runtime.Type)
	}
	if len(kinds) == 0 {
		return nil, nil
	}

	catalog, err := providerctl.BuildCatalog(providerctl.CatalogConfig{
		ProvidersConfig: cfg.Providers,
	})
	if err != nil {
		return nil, fmt.Errorf("build provider catalog: %w", err)
	}

	providers, err := provider.FreezeForKinds(ctx, catalog.Store, kinds)
	if err != nil {
		return nil, fmt.Errorf("freeze providers: %w", err)
	}
	return providers, nil
}

func restoreLockedModules(ctx context.Context, root string, cfg config.Config) error {
	if len(cfg.Modules.Dependencies) == 0 {
		return nil
	}
	lock, err := modulelock.ReadFile(filepath.Join(root, modulelock.FileName))
	if err != nil {
		return fmt.Errorf("read project Module lock: %w", err)
	}
	if err := modulelock.ValidateRequirements(lock, cfg.Modules.Dependencies); err != nil {
		return fmt.Errorf("validate project Module lock: %w", err)
	}
	if len(cfg.Modules.Registries) == 0 {
		return fmt.Errorf("project declares Module dependencies but configures no modules.registries; add a local registry with name and path")
	}
	registries := make([]*modulelock.LocalRegistry, 0, len(cfg.Modules.Registries))
	for _, configured := range cfg.Modules.Registries {
		registry, err := modulelock.NewLocalRegistry(configured.Name, configured.Path)
		if err != nil {
			return fmt.Errorf("configure Module registry %q: %w", configured.Name, err)
		}
		registries = append(registries, registry)
	}
	stateRoot := config.ProjectStateDir(root)
	if _, err := modulelock.InstallLockedFromLocalRegistries(ctx, lock, modulelock.InstallOptions{
		CASRoot:     filepath.Join(stateRoot, "module-cache"),
		InstallRoot: filepath.Join(stateRoot, "modules"),
	}, registries...); err != nil {
		return fmt.Errorf("restore locked project Modules: %w", err)
	}
	return nil
}
