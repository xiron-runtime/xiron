package cli

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"
	"github.com/xiron-runtime/xiron/application/config"
	"github.com/xiron-runtime/xiron/application/internal/cli/bootstrap"
	"github.com/xiron-runtime/xiron/application/internal/cli/build"
	"github.com/xiron-runtime/xiron/application/internal/cli/builtins"
	"github.com/xiron-runtime/xiron/application/internal/cli/command"
	"github.com/xiron-runtime/xiron/application/internal/cli/daemon"
	"github.com/xiron-runtime/xiron/application/internal/cli/executor"
	"github.com/xiron-runtime/xiron/application/internal/cli/initcmd"
	installcmd "github.com/xiron-runtime/xiron/application/internal/cli/installcmd"
	"github.com/xiron-runtime/xiron/application/internal/cli/instance"
	modulecmd "github.com/xiron-runtime/xiron/application/internal/cli/module"
	"github.com/xiron-runtime/xiron/application/internal/cli/newcmd"
	providercmd "github.com/xiron-runtime/xiron/application/internal/cli/provider"
	"github.com/xiron-runtime/xiron/application/internal/cli/register"
	resultcmd "github.com/xiron-runtime/xiron/application/internal/cli/result"
	"github.com/xiron-runtime/xiron/application/internal/cli/run"
	versioncmd "github.com/xiron-runtime/xiron/application/internal/cli/version"
	buildversion "github.com/xiron-runtime/xiron/shared/version"
)

var cfgFile string

// buildProjectBeforeRun is the same pipeline used by `xiron build`.
// Keeping this seam makes the bare-command ordering testable without a runtime
// registry or a live Xiron Engine process.
var buildProjectBeforeRun = build.ExecuteWith

var RootCmd = &cobra.Command{
	Use:     command.Xiron,
	Short:   "Build the project and start its foreground runtime.",
	Long:    "With no subcommand, Xiron builds and registers the project's Assemblies using the same pipeline as `xiron build`, then starts the foreground project runtime. Use `xiron build` to build and register without starting that runtime.",
	Version: buildversion.String(),
	RunE:    runProjectRuntime,
}

// Execute is called by main.go to start the CLI.
func Execute() error {
	return ExecuteContext(context.Background())
}

// ExecuteContext runs the CLI with a process-lifecycle context. The foreground
// project runtime receives an interrupt and is reaped before this method
// returns, so graceful shutdown can release its store lease.
func ExecuteContext(ctx context.Context) error {
	// Errors bubble up to main.go so there is exactly one, uniformly styled
	// error surface. SilenceUsage keeps spurious usage dumps out of error
	// output (each command owns its usage via cmd.Help()).
	RootCmd.SilenceErrors = true
	RootCmd.SilenceUsage = true
	return RootCmd.ExecuteContext(ctx)
}

func init() {
	RootCmd.PersistentFlags().StringVar(&cfgFile, "config", "", "project config file (defaults to xiron.config.json, then xiron.config.yaml/yml)")
	RootCmd.PersistentFlags().String("log-level", "info", "Set the assemblies logging level")
	RootCmd.PersistentFlags().BoolP("verbose", "v", false, "Enable verbose output (shows runtime logs)")
	RootCmd.PersistentFlags().String("remote", "", "Remote Xiron runtime endpoint (e.g., https://api.xiron.example.com)")
	RootCmd.PersistentFlags().String("engine-path", "", "Path to the Xiron runtime binary")
	RootCmd.PersistentFlags().Bool("force", false, "Force replacement (clear existing state before the command acts)")
	RootCmd.PersistentFlags().String("durability", "", "Execution durability mode: none, history, or durable (overrides runtime.execution.durability)")

	// --port applies to the project runtime that bare `xiron` starts. It is a
	// local flag so `xiron run --port` keeps its own endpoint-override
	// meaning, and the configuration loader owns the precedence and validation
	// exactly once.
	RootCmd.Flags().String("port", "", "Port for the project runtime (integer or \"auto\"; overrides runtime.port)")

	// Load the effective configuration once flags are parsed and inject it on
	// the command context so every subcommand can read it without touching
	// Viper itself. Direct Executor invocation is deliberately
	// project-independent and must not load xiron.config.*, so it opts out.
	RootCmd.PersistentPreRunE = func(cmd *cobra.Command, args []string) error {
		if run.DirectMode(cmd) {
			return nil
		}
		cfg, err := loadConfig(cmd)
		if err != nil {
			return err
		}
		cmd.SetContext(config.NewContext(cmd.Context(), cfg))
		return nil
	}

	RootCmd.AddCommand(
		run.New(),
		daemon.New(),
		initcmd.New(),
		build.New(),
		register.New(),
		instance.New(),
		resultcmd.New(),
		executor.New(),
		executor.NewDeprecatedAlias(),
		executor.NewAddCmd(),
		executor.NewRemoveCmd(),
		newcmd.New(),
		versioncmd.New(),
		installcmd.New(),
		modulecmd.New(),
		providercmd.New(),
		builtins.New(),
	)
}

// loadConfig assembles the effective configuration from the resolved project
// directory and the parsed command-line overrides.
func loadConfig(cmd *cobra.Command) (config.Config, error) {
	projectDir, err := os.Getwd()
	if err != nil {
		return config.Config{}, fmt.Errorf("get current directory: %w", err)
	}

	// Subcommands may redirect the project root with --root. The config is
	// then resolved from that directory so it follows the project root.
	if root, err := cmd.Flags().GetString("root"); err == nil && root != "" {
		if filepath.IsAbs(root) {
			projectDir = root
		} else {
			projectDir = filepath.Join(projectDir, root)
		}
		projectDir = filepath.Clean(projectDir)
	}

	cli := map[string]any{}

	if remote, _ := cmd.Flags().GetString("remote"); remote != "" {
		cli["daemon.endpoint"] = remote
	}
	if path, _ := cmd.Flags().GetString("engine-path"); path != "" {
		cli["daemon.enginePath"] = path
	}
	if durability, _ := cmd.Flags().GetString("durability"); durability != "" {
		cli["runtime.execution.durability"] = durability
	}
	// --port is defined only on the root command (bare `xiron`); subcommands
	// such as `run` define their own --port with endpoint-override semantics.
	// The root command is the only one without a parent; comparing against the
	// RootCmd value here would create an initialization cycle.
	if cmd.Parent() == nil {
		if port, _ := cmd.Flags().GetString("port"); port != "" {
			cli["runtime.port"] = port
		}
	}

	opts := config.Options{
		ProjectDir:  projectDir,
		Environment: true,
		CLI:         cli,
	}

	if cfgFile != "" {
		opts.ProjectPath = cfgFile
		opts.ProjectDir = filepath.Dir(cfgFile)
	}

	return config.Load(opts)
}

// runProjectRuntimeProcess starts the foreground Xiron Engine child and gives it a
// bounded graceful-shutdown window when the CLI context is cancelled. The child
// is always waited/reaped before returning.
func runProjectRuntimeProcess(ctx context.Context, command *exec.Cmd) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := command.Start(); err != nil {
		return fmt.Errorf("start project runtime: %w", err)
	}

	waited := make(chan error, 1)
	go func() { waited <- command.Wait() }()

	select {
	case err := <-waited:
		return err
	case <-ctx.Done():
		if command.Process != nil {
			_ = command.Process.Signal(os.Interrupt)
		}
		timer := time.NewTimer(12 * time.Second)
		defer timer.Stop()
		select {
		case err := <-waited:
			return err
		case <-timer.C:
			if command.Process != nil {
				_ = command.Process.Kill()
			}
			return fmt.Errorf("project runtime did not stop after interrupt: %w", <-waited)
		}
	}
}

// runProjectRuntime is the entry point for bare `xiron` command.
// It starts the project runtime in the foreground (like `npm run dev`).
func runProjectRuntime(cmd *cobra.Command, args []string) error {
	// Load config to get project root
	cfg, err := loadConfig(cmd)
	if err != nil {
		return err
	}

	// The bare `xiron` command starts a project runtime, so it must only run
	// inside a project. ProjectDir always resolves to a usable root (falling
	// back to the working directory for path resolution), so the real "is
	// this a project" signal is ConfigFile — the project configuration
	// (xiron.config.*) that was actually loaded, whether by discovery or
	// via --config.
	if cfg.ConfigFile == "" {
		return fmt.Errorf("no Xiron project found in current directory or ancestors; run `xiron init` first")
	}

	// Bare `xiron` is the development entry point: build and register the
	// project's declared Assemblies before starting Xiron Engine This uses exactly
	// the same pipeline as `xiron build`, including manifest compilation,
	// executor resolution, and immutable build-record persistence.
	verbose, _ := cmd.Flags().GetBool("verbose")
	force, _ := cmd.Flags().GetBool("force")
	if err := buildProjectBeforeRun(cmd, build.Options{
		Root:    cfg.ProjectDir,
		Verbose: verbose,
		Force:   force,
	}); err != nil {
		return fmt.Errorf("build project before starting runtime: %w", err)
	}

	// Build the xiron-engine command
	engineBin, err := bootstrap.EngineBinaryPath(cfg)
	if err != nil {
		return fmt.Errorf("find xiron-engine binary: %w", err)
	}

	// Prepare arguments for xiron-engine --project
	engineArgs := []string{
		"--project",
		"--project-root", cfg.ProjectDir,
		"--host", cfg.Runtime.Host,
	}

	// Add port if configured
	if !cfg.Runtime.Port.IsAuto() {
		engineArgs = append(engineArgs, "--port", fmt.Sprintf("%d", cfg.Runtime.Port.Number))
	}

	// Add executor store if configured
	if store := cfg.Executors.StoreDir; store != "" {
		engineArgs = append(engineArgs, "--executor-store", store)
	}

	// Add detached drain timeout if configured
	if cfg.Runtime.DetachedDrainTimeout != "" {
		engineArgs = append(engineArgs, "--detached-drain-timeout", cfg.Runtime.DetachedDrainTimeout)
	}

	// Add workers
	engineArgs = append(engineArgs, "--workers", fmt.Sprintf("%d", cfg.Runtime.Workers.Max))

	// Add storage backend and data dir
	driver := cfg.Storage.Driver
	if driver == "" {
		driver = cfg.Storage.Provider
	}
	if driver != "" {
		engineArgs = append(engineArgs, "--storage-driver", driver)
	}

	dir := cfg.Storage.Directory
	if dir == "" {
		dir = cfg.Storage.Path
	}
	if dir != "" {
		engineArgs = append(engineArgs, "--data-dir", dir)
		engineArgs = append(engineArgs, "--storage-path", dir)
	}
	if cfg.Storage.DSN != "" {
		engineArgs = append(engineArgs, "--storage-dsn", cfg.Storage.DSN)
	}

	// Add durability mode (deployment-level; project config rejects it)
	durability := cfg.Runtime.Execution.Durability
	if durability != "" {
		engineArgs = append(engineArgs, "--durability", durability)
	}
	if cfg.Runtime.Execution.Retention.MaxAge != "" {
		engineArgs = append(engineArgs, "--retention-max-age", cfg.Runtime.Execution.Retention.MaxAge)
	}
	if cfg.Runtime.Execution.Retention.MaxArtifactsPerVersion > 0 {
		engineArgs = append(engineArgs, "--retention-max-artifacts-per-version", fmt.Sprintf("%d", cfg.Runtime.Execution.Retention.MaxArtifactsPerVersion))
	}

	// Operational wait/timer policy is deployment-level: the project file
	// rejects it, so the effective values come from global config, the
	// environment, or compiled defaults. Forward what Load validated so the
	// runtime enforces the same policy Xiron resolved.
	if policy := cfg.Runtime.Execution.WaitDeadlinePolicy; policy != "" {
		engineArgs = append(engineArgs, "--wait-deadline-policy", policy)
	}
	if lifetime := cfg.Runtime.Execution.MaxLifetime; lifetime != "" {
		engineArgs = append(engineArgs, "--execution-max-lifetime", lifetime)
	}
	if interval := cfg.Runtime.Execution.TimerPoll.Interval; interval != "" {
		engineArgs = append(engineArgs, "--timer-poll-interval", interval)
	}
	if batchSize := cfg.Runtime.Execution.TimerPoll.BatchSize; batchSize > 0 {
		engineArgs = append(engineArgs, "--timer-poll-batch-size", fmt.Sprintf("%d", batchSize))
	}

	// The built-in capability policy travels with the runtime: it states what
	// the built-in executors may reach, and the runtime enforces it.
	policy, err := cfg.BuiltinPolicy()
	if err != nil {
		return err
	}
	policyJSON, err := config.BuiltinPolicyJSON(policy)
	if err != nil {
		return err
	}
	engineArgs = append(engineArgs, "--builtin-policy", policyJSON)

	// Execute xiron-engine with the project's stdout/stderr so the user sees the logs
	engineCmd := exec.Command(engineBin, engineArgs...)
	engineCmd.Stdout = cmd.OutOrStdout()
	engineCmd.Stderr = cmd.ErrOrStderr()

	// Forward environment
	engineCmd.Env = os.Environ()

	// Add XIRON_API_TOKEN if set
	if token := os.Getenv("XIRON_API_TOKEN"); token != "" {
		engineCmd.Env = append(engineCmd.Env, "XIRON_API_TOKEN="+token)
	}

	// Run and wait. CommandContext is intentionally not used: its cancellation
	// kills the child before Xiron Engine can drain instances and release its lease.
	if err := runProjectRuntimeProcess(cmd.Context(), engineCmd); err != nil {
		// Check if it was a signal interrupt
		if exitErr, ok := err.(*exec.ExitError); ok {
			if ws := exitErr.Sys(); ws != nil {
				if signum, ok := ws.(interface{ Signal() os.Signal }); ok {
					if signum.Signal() == os.Interrupt {
						return nil // Clean shutdown on Ctrl-C
					}
				}
			}
		}
		return fmt.Errorf("project runtime stopped: %w", err)
	}

	return nil
}
