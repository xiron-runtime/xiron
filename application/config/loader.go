package config

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/spf13/viper"
	"github.com/xiron-runtime/xiron/shared/types/core"
)

// Options controls how Load assembles the effective configuration.
type Options struct {
	// ProjectDir is the project root used to locate the project configuration
	// (xiron.config.json/.yaml/.yml) and to resolve relative paths. It may be
	// empty.
	ProjectDir string

	// GlobalPath overrides the global configuration file. When empty the
	// default ~/.config/xiron/config.yaml is used.
	GlobalPath string

	// ProjectPath overrides the project configuration file. When empty it is
	// derived from ProjectDir (xiron.config.json/.yaml/.yml).
	ProjectPath string

	// Environment enables XIRON_* environment-variable overrides.
	Environment bool

	// CLI holds the final command-level overrides keyed by config path, e.g.
	// {"daemon.endpoint": "...", "runtime.execution.mode": "detach"}.
	CLI map[string]any
}

// Load assembles the effective configuration in precedence order:
//
//	Defaults() → global config → project config → environment → CLI
func Load(opts Options) (Config, error) {
	cfg := Defaults()

	v := viper.New()
	registerDefaults(v, cfg)

	// Global user configuration. The global file is also the machine-level
	// surface for runtime defaults, so it is read before the project.
	globalPath := opts.GlobalPath
	if globalPath == "" {
		var err error
		globalPath, err = GlobalConfigPath()
		if err != nil {
			return Config{}, err
		}
	}
	if fileExists(globalPath) {
		if err := validateConfigFile(globalPath, globalScope); err != nil {
			return Config{}, err
		}
		v.SetConfigFile(globalPath)
		if err := v.ReadInConfig(); err != nil {
			return Config{}, fmt.Errorf("read global config: %w", err)
		}
	}

	// Project configuration.
	projectPath := opts.ProjectPath
	var extraCandidates []string
	if projectPath == "" && opts.ProjectDir != "" {
		projectPath, extraCandidates = findProjectConfig(opts.ProjectDir)
		for _, p := range extraCandidates {
			cfg.Warnings = append(cfg.Warnings, fmt.Sprintf(
				"multiple xiron.config.* candidates found; using %s (also found: %s)", projectPath, p,
			))
		}
	}
	if projectPath != "" {
		if !fileExists(projectPath) {
			return Config{}, fmt.Errorf("project config not found: %s", projectPath)
		}
		if isLegacyConfigName(projectPath) {
			return Config{}, fmt.Errorf(
				"project config uses the removed name %s: rename it to xiron.config.json, xiron.config.yaml, or xiron.config.yml",
				filepath.Base(projectPath),
			)
		}
		if err := validateConfigFile(projectPath, projectScope); err != nil {
			return Config{}, err
		}
		v.SetConfigFile(projectPath)
		if err := v.MergeInConfig(); err != nil {
			return Config{}, fmt.Errorf("read project config: %w", err)
		}
		cfg.ConfigFile = projectPath
	} else if opts.ProjectDir != "" {
		// The xiron.yaml / xiron.yml names are reserved for the YAML
		// authoring surface and were removed as config names. Refuse to run
		// with defaults when one sits in the project root.
		if legacy := legacyConfigName(opts.ProjectDir); legacy != "" {
			return Config{}, fmt.Errorf(
				"project config uses the removed name %s: rename it to xiron.config.json, xiron.config.yaml, or xiron.config.yml",
				legacy,
			)
		}
	}

	// Environment variables are read only from the canonical XIRON namespace.
	if opts.Environment {
		if err := bindEnvironment(v); err != nil {
			return Config{}, err
		}
	}

	// Command-line overrides.
	for key, value := range opts.CLI {
		v.Set(key, value)
	}

	// runtime.port is a union in the configuration file (integer or "auto")
	// and can arrive as a string from the environment. Normalize it once, at
	// this seam, so decoding and every downstream consumer see one type.
	if err := normalizeRuntimePort(v); err != nil {
		return Config{}, err
	}

	if err := v.Unmarshal(&cfg); err != nil {
		return Config{}, fmt.Errorf("decode configuration: %w", err)
	}

	durability, err := core.NormalizeDurability(cfg.Runtime.Execution.Durability)
	if err != nil {
		return Config{}, err
	}
	cfg.Runtime.Execution.Durability = durability

	// Operational wait and timer policy is validated at load time so a bad
	// deployment value fails `xiron build`/`xiron run` instead of surfacing as
	// a partially applied bound inside the engine. These are deployment-level
	// settings; project files are refused earlier by validateConfigFile.
	waitPolicy, err := core.NormalizeWaitDeadlinePolicy(cfg.Runtime.Execution.WaitDeadlinePolicy)
	if err != nil {
		return Config{}, fmt.Errorf("runtime.execution.waitDeadlinePolicy: %w", err)
	}
	cfg.Runtime.Execution.WaitDeadlinePolicy = waitPolicy
	if _, err := core.ValidateExecutionMaxLifetime(cfg.Runtime.Execution.MaxLifetime); err != nil {
		return Config{}, fmt.Errorf("runtime.execution.maxLifetime: %w", err)
	}
	if _, err := core.ValidateTimerPollInterval(cfg.Runtime.Execution.TimerPoll.Interval); err != nil {
		return Config{}, fmt.Errorf("runtime.execution.timerPoll.interval: %w", err)
	}
	if err := core.ValidateTimerPollBatchSize(cfg.Runtime.Execution.TimerPoll.BatchSize); err != nil {
		return Config{}, fmt.Errorf("runtime.execution.timerPoll.batchSize: %w", err)
	}

	// The project root is the directory that owns the project configuration
	// (xiron.config.*). When --config selects a file, the root is that file's
	// directory; otherwise it is the nearest ancestor of the working directory
	// that holds a project config, falling back to the working directory. All
	// project-relative paths (local executor roots, storage, entry) resolve
	// against this root.
	cfg.ProjectDir = projectRootFor(opts, projectPath)

	resolvePaths(&cfg, cfg.ProjectDir)

	// The built-in policy is resolved here so a configuration that asks for
	// more than the compiled-in ceilings fails when the configuration is
	// loaded, rather than when a capability first reaches for the limit.
	if _, err := cfg.BuiltinPolicy(); err != nil {
		return Config{}, err
	}

	if err := validateAssemblyDeclarations(&cfg); err != nil {
		return Config{}, fmt.Errorf("invalid assemblies: %w", err)
	}
	if err := validateModulesConfig(&cfg); err != nil {
		return Config{}, fmt.Errorf("invalid modules: %w", err)
	}

	return cfg, nil
}

// projectRootFor derives the effective project root from the loader options
// and the discovered project-config path.
func projectRootFor(opts Options, projectPath string) string {
	switch {
	case projectPath != "":
		abs, err := filepath.Abs(filepath.Dir(projectPath))
		if err == nil {
			return abs
		}
		return filepath.Dir(projectPath)
	case opts.ProjectPath != "":
		abs, err := filepath.Abs(filepath.Dir(opts.ProjectPath))
		if err == nil {
			return abs
		}
		return filepath.Dir(opts.ProjectPath)
	case opts.ProjectDir != "":
		abs, err := filepath.Abs(opts.ProjectDir)
		if err == nil {
			return abs
		}
		return opts.ProjectDir
	default:
		return ""
	}
}

// bindEnvironment binds every known configuration key to the XIRON namespace. Binding known keys (rather
// than relying only on AutomaticEnv) keeps defaults, global/project values,
// and environment overrides on the same precedence path.
func bindEnvironment(v *viper.Viper) error {
	v.SetEnvPrefix("XIRON")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_", "-", "_"))

	// Keys with short deployment aliases are bound below in a deliberate
	// order; do not pre-bind their mechanically-derived names here, otherwise
	// a full config-path value could outrank a short-form deployment alias.
	specialKeys := map[string]struct{}{
		"runtime.execution.durability":          {},
		"runtime.execution.waitDeadlinePolicy":  {},
		"runtime.execution.maxLifetime":         {},
		"runtime.execution.timerPoll.interval":  {},
		"runtime.execution.timerPoll.batchSize": {},
	}
	keys := v.AllKeys()
	sort.Strings(keys)
	for _, key := range keys {
		if _, special := specialKeys[key]; special {
			continue
		}
		envKey := strings.ToUpper(strings.NewReplacer(".", "_", "-", "_").Replace(key))
		if err := v.BindEnv(key, "XIRON_"+envKey); err != nil {
			return fmt.Errorf("bind %s environment: %w", key, err)
		}
	}

	// These deployment controls have short, documented names in addition to
	// their mechanically-derived config paths. Keep both spellings available
	// with the short deployment alias taking precedence over the full config-path spelling.
	aliases := []struct {
		key   string
		names []string
	}{
		{
			key: "runtime.execution.durability",
			names: []string{
				"XIRON_EXECUTION_DURABILITY", "XIRON_RUNTIME_EXECUTION_DURABILITY",
			},
		},
		{
			key: "runtime.execution.waitDeadlinePolicy",
			names: []string{
				"XIRON_WAIT_DEADLINE_POLICY", "XIRON_RUNTIME_EXECUTION_WAIT_DEADLINE_POLICY",
			},
		},
		{
			key: "runtime.execution.maxLifetime",
			names: []string{
				"XIRON_EXECUTION_MAX_LIFETIME", "XIRON_RUNTIME_EXECUTION_MAX_LIFETIME",
			},
		},
		{
			key: "runtime.execution.timerPoll.interval",
			names: []string{
				"XIRON_TIMER_POLL_INTERVAL", "XIRON_RUNTIME_EXECUTION_TIMERPOLL_INTERVAL",
			},
		},
		{
			key: "runtime.execution.timerPoll.batchSize",
			names: []string{
				"XIRON_TIMER_POLL_BATCH_SIZE", "XIRON_RUNTIME_EXECUTION_TIMERPOLL_BATCHSIZE",
			},
		},
	}
	for _, alias := range aliases {
		if err := v.BindEnv(append([]string{alias.key}, alias.names...)...); err != nil {
			return fmt.Errorf("bind %s environment aliases: %w", alias.key, err)
		}
	}
	return nil
}

// registerDefaults seeds every config key with its default so that partial
// overrides from lower layers fall through to the compiled-in value.
func registerDefaults(v *viper.Viper, cfg Config) {
	v.SetDefault("name", cfg.Name)
	v.SetDefault("version", cfg.Version)
	v.SetDefault("lang", cfg.Lang)

	v.SetDefault("runtime.host", cfg.Runtime.Host)
	v.SetDefault("runtime.port", cfg.Runtime.Port)
	v.SetDefault("runtime.execution.mode", cfg.Runtime.Execution.Mode)
	v.SetDefault("runtime.execution.timeout", cfg.Runtime.Execution.Timeout)
	v.SetDefault("runtime.execution.durability", cfg.Runtime.Execution.Durability)
	v.SetDefault("runtime.execution.retention.maxAge", cfg.Runtime.Execution.Retention.MaxAge)
	v.SetDefault("runtime.execution.retention.maxArtifactsPerVersion", cfg.Runtime.Execution.Retention.MaxArtifactsPerVersion)
	v.SetDefault("runtime.execution.waitDeadlinePolicy", cfg.Runtime.Execution.WaitDeadlinePolicy)
	v.SetDefault("runtime.execution.maxLifetime", cfg.Runtime.Execution.MaxLifetime)
	v.SetDefault("runtime.execution.timerPoll.interval", cfg.Runtime.Execution.TimerPoll.Interval)
	v.SetDefault("runtime.execution.timerPoll.batchSize", cfg.Runtime.Execution.TimerPoll.BatchSize)
	v.SetDefault("runtime.workers.min", cfg.Runtime.Workers.Min)
	v.SetDefault("runtime.workers.max", cfg.Runtime.Workers.Max)
	v.SetDefault("runtime.detachedDrainTimeout", cfg.Runtime.DetachedDrainTimeout)

	v.SetDefault("daemon.endpoint", cfg.Daemon.Endpoint)
	v.SetDefault("daemon.socket", cfg.Daemon.Socket)
	v.SetDefault("daemon.enginePath", cfg.Daemon.EnginePath)
	v.SetDefault("daemon.pidFile", cfg.Daemon.PIDFile)

	v.SetDefault("storage.provider", cfg.Storage.Provider)
	v.SetDefault("storage.driver", cfg.Storage.Driver)
	v.SetDefault("storage.directory", cfg.Storage.Directory)
	v.SetDefault("storage.path", cfg.Storage.Path)
	v.SetDefault("storage.dsn", cfg.Storage.DSN)

	v.SetDefault("inspector.enabled", cfg.Inspector.Enabled)
	v.SetDefault("inspector.address", cfg.Inspector.Address)

	if len(cfg.Executors.Registries) > 0 {
		items := make([]map[string]any, 0, len(cfg.Executors.Registries))
		for _, reg := range cfg.Executors.Registries {
			items = append(items, map[string]any{
				"name": reg.Name,
				"url":  reg.URL,
			})
		}
		v.SetDefault("executors.registries", items)
	}

	v.SetDefault("executors.storeDir", cfg.Executors.StoreDir)
	if len(cfg.Executors.DefaultRegistries) > 0 {
		v.SetDefault("executors.defaultRegistries", cfg.Executors.DefaultRegistries)
	}
	if len(cfg.Executors.LocalRoots) > 0 {
		v.SetDefault("executors.localRoots", cfg.Executors.LocalRoots)
	}

	if len(cfg.Providers.Registries) > 0 {
		items := make([]map[string]any, 0, len(cfg.Providers.Registries))
		for _, reg := range cfg.Providers.Registries {
			items = append(items, map[string]any{
				"name": reg.Name,
				"url":  reg.URL,
			})
		}
		v.SetDefault("providers.registries", items)
	}

	v.SetDefault("providers.storeDir", cfg.Providers.StoreDir)
	if len(cfg.Providers.DefaultRegistries) > 0 {
		v.SetDefault("providers.defaultRegistries", cfg.Providers.DefaultRegistries)
	}
	if len(cfg.Providers.LocalRoots) > 0 {
		v.SetDefault("providers.localRoots", cfg.Providers.LocalRoots)
	}
	v.SetDefault("dev.maxWorkers", cfg.Dev.MaxWorkers)
	v.SetDefault("entry", cfg.Entry)
	v.SetDefault("variables", cfg.Variables)

	v.SetDefault("builtins.filesystem.roots", cfg.Builtins.Filesystem.Roots)
	v.SetDefault("builtins.command.allowedExecutables", cfg.Builtins.Command.AllowedExecutables)
	v.SetDefault("builtins.http.allowedHosts", cfg.Builtins.HTTP.AllowedHosts)
	v.SetDefault("builtins.limits.maxCommandOutputBytes", cfg.Builtins.Limits.MaxCommandOutputBytes)
	v.SetDefault("builtins.limits.maxHTTPRequestBodyBytes", cfg.Builtins.Limits.MaxHTTPRequestBodyBytes)
	v.SetDefault("builtins.limits.maxHTTPResponseBytes", cfg.Builtins.Limits.MaxHTTPResponseBytes)
	v.SetDefault("builtins.limits.maxFileReadBytes", cfg.Builtins.Limits.MaxFileReadBytes)
	v.SetDefault("builtins.limits.maxDirectoryEntries", cfg.Builtins.Limits.MaxDirectoryEntries)
	v.SetDefault("builtins.limits.defaultTimeout", cfg.Builtins.Limits.DefaultTimeout)
}

// resolvePaths expands any relative or "~"-prefixed path fields against the
// project root so downstream consumers always receive absolute paths.
func resolvePaths(cfg *Config, projectDir string) {
	if cfg.Storage.Driver == "" {
		cfg.Storage.Driver = cfg.Storage.Provider
	}
	if cfg.Storage.Provider == "" {
		cfg.Storage.Provider = cfg.Storage.Driver
	}
	if cfg.Storage.Path == "" {
		cfg.Storage.Path = cfg.Storage.Directory
	}
	if cfg.Storage.Directory == "" {
		cfg.Storage.Directory = cfg.Storage.Path
	}
	cfg.Storage.Directory = Expand(cfg.Storage.Directory, projectDir)
	cfg.Storage.Path = Expand(cfg.Storage.Path, projectDir)
	cfg.Daemon.Socket = Expand(cfg.Daemon.Socket, projectDir)
	cfg.Daemon.PIDFile = Expand(cfg.Daemon.PIDFile, projectDir)
	cfg.Executors.StoreDir = Expand(cfg.Executors.StoreDir, projectDir)
	cfg.Providers.StoreDir = Expand(cfg.Providers.StoreDir, projectDir)
	cfg.Entry = Expand(cfg.Entry, projectDir)
	for i := range cfg.Assemblies {
		if cfg.Assemblies[i].Entry != "" {
			cfg.Assemblies[i].Entry = Expand(cfg.Assemblies[i].Entry, projectDir)
		}
	}

	if cfg.Daemon.EnginePath != "" {
		cfg.Daemon.EnginePath = Expand(cfg.Daemon.EnginePath, projectDir)
	}

	for i := range cfg.Executors.LocalRoots {
		cfg.Executors.LocalRoots[i] = Expand(cfg.Executors.LocalRoots[i], projectDir)
	}

	for i := range cfg.Providers.LocalRoots {
		cfg.Providers.LocalRoots[i] = Expand(cfg.Providers.LocalRoots[i], projectDir)
	}
	for i := range cfg.Modules.LocalModules {
		cfg.Modules.LocalModules[i] = Expand(cfg.Modules.LocalModules[i], projectDir)
	}
	for i := range cfg.Modules.Registries {
		cfg.Modules.Registries[i].Path = Expand(cfg.Modules.Registries[i].Path, projectDir)
	}

	resolveBuiltinPaths(cfg, projectDir)

	for i := range cfg.Executors.Registries {
		reg := &cfg.Executors.Registries[i]
		if reg.Name == "local" && reg.URL != "" && reg.URL != "local://" {
			reg.URL = Expand(reg.URL, projectDir)
		}
	}
}

// findProjectConfig locates the project configuration file by its modern name,
// walking upward from projectDir until it finds one or reaches the user's home
// directory or the fileassembly root. The legacy xiron.yaml/xiron.yml names
// are deliberately not accepted. It returns the chosen file and any other
// candidates found in the same directory so callers can warn about ambiguity.
func findProjectConfig(projectDir string) (string, []string) {
	dir, err := filepath.Abs(projectDir)
	if err != nil {
		dir = projectDir
	}
	home, err := os.UserHomeDir()
	if err != nil {
		home = ""
	}
	if home != "" {
		home, _ = filepath.Abs(home)
	}

	var others []string
	for {
		found := ""
		for _, name := range []string{"xiron.config.json", "xiron.config.yaml", "xiron.config.yml"} {
			p := filepath.Join(dir, name)
			if fileExists(p) {
				if found == "" {
					found = p
				} else {
					others = append(others, p)
				}
			}
		}
		if found != "" {
			return found, others
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			return "", others
		}
		if home != "" && filepath.Clean(dir) == filepath.Clean(home) {
			return "", others
		}
		dir = parent
	}
}

// legacyConfigName returns the removed legacy project-config name present in
// projectDir, or the empty string.
func legacyConfigName(projectDir string) string {
	for _, name := range []string{"xiron.yaml", "xiron.yml"} {
		p := filepath.Join(projectDir, name)
		if fileExists(p) {
			return name
		}
	}
	return ""
}

// isLegacyConfigName reports whether path uses a removed legacy config name.
func isLegacyConfigName(path string) bool {
	switch filepath.Base(path) {
	case "xiron.yaml", "xiron.yml":
		return true
	default:
		return false
	}
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}
