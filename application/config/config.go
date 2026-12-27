// Package config produces the effective Xiron runtime configuration.
//
// Configuration is assembled from several layers, each overriding the one
// below it:
//
//  1. built-in defaults
//  2. global user configuration  (~/.config/xiron/config.yaml)
//  3. project configuration       (xiron.config.json | xiron.config.yaml | xiron.config.yml)
//  4. environment variables       (XIRON_*)
//  5. command-line overrides      (Options.CLI)
//
// The rest of Xiron never touches Viper or the YAML representation. It only
// sees this typed Config, which is why the loader is the only file in this
// package that depends on Viper.
package config

import (
	"os"
	"path/filepath"

	"github.com/xiron-runtime/xiron/shared/types/core"
)

// Config is the effective Xiron configuration.
type Config struct {
	// Name is the project-level identity of the Assembly this project
	// defines. It is owned by the project configuration (xiron.config.*) —
	// authored sources that also carry a name must agree with it.
	Name string `yaml:"name,omitempty" mapstructure:"name"`

	// Version is the Assembly version. It participates in Assembly identity
	// and build hashing, so it is owned by the project configuration.
	Version string `yaml:"version,omitempty" mapstructure:"version"`

	// Lang is the canonical authoring language. It defaults to "typescript".
	Lang string `yaml:"lang,omitempty" mapstructure:"lang"`

	// Entry is the legacy singular assembly source file relative to the
	// project root (e.g. "assembly.ts" or "assembly.yaml"). It is superseded
	// by Assemblies: a project that declares Assemblies must not also set
	// Entry, and a project that sets neither is migrated to a single
	// declaration named after the project (see EffectiveAssemblies). When
	// Entry is empty and no Assemblies are declared the default entry for the
	// resolved language is used.
	Entry string `yaml:"entry,omitempty" mapstructure:"entry"`

	// Assemblies is the ordered list of Assemblies this project defines. Each
	// declaration names an Assembly and its entry source. Names must be unique
	// within the project and at most one declaration may be the default.
	Assemblies []AssemblyDeclaration `yaml:"assemblies,omitempty" mapstructure:"assemblies"`

	// Variables are project-level values passed into the compiled assembly
	// manifest. They have no meaning to the runtime itself.
	Variables map[string]any `yaml:"variables,omitempty" mapstructure:"variables"`

	Runtime   RuntimeConfig   `yaml:"runtime" mapstructure:"runtime"`
	Daemon    DaemonConfig    `yaml:"daemon" mapstructure:"daemon"`
	Storage   StorageConfig   `yaml:"storage" mapstructure:"storage"`
	Executors ExecutorsConfig `yaml:"executors" mapstructure:"executors"`
	Providers ProvidersConfig `yaml:"providers" mapstructure:"providers"`
	Modules   ModulesConfig   `yaml:"modules" mapstructure:"modules"`
	Inspector InspectorConfig `yaml:"inspector" mapstructure:"inspector"`

	// Builtins bounds the built-in executors Xiron Engine provides.
	// It can only narrow the limits compiled into the runtime.
	Builtins BuiltinsConfig `yaml:"builtins,omitempty" mapstructure:"builtins"`

	// Dev controls developer-experience options.
	Dev DevConfig `yaml:"dev,omitempty" mapstructure:"dev"`

	// ProjectDir is the absolute path of the project root: the directory that
	// owns the project configuration (xiron.config.*). It is computed during
	// Load and never read from a configuration file. Downstream consumers use
	// it to resolve project-relative paths (implicit executor roots, build
	// artifacts).
	ProjectDir string `yaml:"-" mapstructure:"-"`

	// ConfigFile is the absolute path of the effective project configuration
	// file (xiron.config.json/yaml/yml) actually loaded, when one was found.
	// It participates in build fingerprints and is never read from a file.
	ConfigFile string `yaml:"-" mapstructure:"-"`

	// Warnings surfaces non-fatal configuration notices (for example multiple
	// xiron.config.* candidates found during discovery). It is never loaded
	// from a configuration file.
	Warnings []string `yaml:"-" mapstructure:"-"`
}

// RuntimeConfig holds Xiron Engine-related runtime defaults.
type RuntimeConfig struct {
	// Host is the interface the project runtime binds to. It defaults to
	// "localhost": the project runtime is a local, loopback-first endpoint,
	// not a publicly reachable service.
	Host string `yaml:"host,omitempty" mapstructure:"host"`

	// Port is the TCP port the project runtime listens on. It is either
	// "auto" (the default), where the OS assigns an available port, or an
	// explicit port number.
	Port RuntimePort `yaml:"port,omitempty" mapstructure:"port"`

	Execution ExecutionConfig `yaml:"execution" mapstructure:"execution"`
	Workers   WorkerConfig    `yaml:"workers"   mapstructure:"workers"`

	// DetachedDrainTimeout is how long detached capability work may keep
	// running after Xiron Engine begins shutting down, as a duration string such as
	// "30s". Detached work outlives its caller by design, so the drain is
	// bounded rather than unlimited. This is a local engine policy rather than a
	// property of the registered assembly, so it is passed to the daemon and
	// never enters a deployment.
	DetachedDrainTimeout string `yaml:"detachedDrainTimeout,omitempty" mapstructure:"detachedDrainTimeout"`
}

// RuntimePortMode is how the project runtime port is chosen.
type RuntimePortMode string

const (
	// RuntimePortAuto asks the OS for an available port at startup.
	RuntimePortAuto RuntimePortMode = "auto"

	// RuntimePortFixed binds one explicit TCP port.
	RuntimePortFixed RuntimePortMode = "fixed"
)

// RuntimePort is the project runtime's port setting. The configuration file
// accepts either the string "auto" or an integer port number; the loader
// normalizes both (plus environment and CLI values of any of those types)
// into this type before the rest of Xiron sees it, so no other layer has to
// understand the union.
type RuntimePort struct {
	Mode RuntimePortMode `yaml:"mode" mapstructure:"mode"`

	// Number is the explicit port. It is meaningful only when Mode is
	// RuntimePortFixed.
	Number int `yaml:"number,omitempty" mapstructure:"number"`
}

// IsAuto reports whether the port is OS-assigned.
func (p RuntimePort) IsAuto() bool { return p.Mode == RuntimePortAuto }

// Execution durability modes. They are deliberately distinct: retaining
// history is not the same guarantee as resuming unfinished work.
const (
	// DurabilityNone keeps no execution or event history. Executions remain
	// observable in memory while they run, but nothing survives a restart.
	DurabilityNone = core.DurabilityNone

	// DurabilityHistory retains execution and event history for inspection.
	// Unfinished work is not resumed after a restart; it is reported as failed.
	DurabilityHistory = core.DurabilityHistory

	// DurabilityDurable persists transitions and dispatch intents so unfinished
	// work can resume after a restart. It requires a transactional backend.
	DurabilityDurable = core.DurabilityDurable
)

// ExecutionConfig controls how executions behave by default.
type ExecutionConfig struct {
	// Mode is "wait" or "detach".
	Mode string `yaml:"mode" mapstructure:"mode"`

	// Timeout is a duration string such as "30m". Kept as a string so it
	// unmarshals from YAML without custom parsing.
	Timeout string `yaml:"timeout" mapstructure:"timeout"`

	// Durability is the execution durability mode. Modes:
	//   "none"     - no execution/event history is retained
	//   "history"  - history is retained, but unfinished work is not resumed
	//   "durable"  - unfinished work resumes after restart; requires a transactional storage backend
	Durability string `yaml:"durability" mapstructure:"durability"`

	// Retention controls the explicit garbage collection of superseded
	// assembly artifacts at runtime startup. The zero policy retains every
	// artifact.
	Retention RetentionConfig `yaml:"retention" mapstructure:"retention"`

	// WaitDeadlinePolicy is the deployment default action when a wait's
	// deadline passes. It is a deployment-level operational setting: project
	// configuration rejects it. It is also distinct from the per-capability
	// runtimeConfig, which is authored with the assembly.
	WaitDeadlinePolicy string `yaml:"waitDeadlinePolicy,omitempty" mapstructure:"waitDeadlinePolicy"`

	// MaxLifetime bounds an execution's total lifetime as a duration string.
	// "0" disables the bound. It is distinct from Timeout, which bounds one
	// capability invocation, and is rejected from project configuration.
	MaxLifetime string `yaml:"maxLifetime,omitempty" mapstructure:"maxLifetime"`

	// TimerPoll bounds the due-timer consumer. Like the other operational
	// settings here, it belongs to the deployment and not to an assembly.
	TimerPoll TimerPollConfig `yaml:"timerPoll,omitempty" mapstructure:"timerPoll"`
}

// TimerPollConfig bounds the scheduler's due-timer consumer. Durations are
// authored as strings so they unmarshal from YAML and the CLI without custom
// decoding; Load parses and bounds them once, before the rest of Xiron sees
// them.
type TimerPollConfig struct {
	// Interval is the poll cadence, for example "1s".
	Interval string `yaml:"interval,omitempty" mapstructure:"interval"`

	// BatchSize is the maximum number of due timers claimed per pass.
	BatchSize int `yaml:"batchSize,omitempty" mapstructure:"batchSize"`
}

// RetentionConfig bounds superseded assembly artifacts. Artifacts referenced by
// unfinished executions and the current artifact of every registered version
// are always retained, regardless of these limits.
type RetentionConfig struct {
	// MaxAge is the minimum age of a superseded artifact before it may be
	// removed, as a duration string such as "168h". Empty disables age-based
	// pruning.
	MaxAge string `yaml:"maxAge,omitempty" mapstructure:"maxAge"`

	// MaxArtifactsPerVersion bounds the artifacts retained for one
	// assembly/version. Zero disables count-based pruning.
	MaxArtifactsPerVersion int `yaml:"maxArtifactsPerVersion,omitempty" mapstructure:"maxArtifactsPerVersion"`
}

// WorkerConfig describes the executor worker pool.
type WorkerConfig struct {
	Min int `yaml:"min,omitempty" mapstructure:"min"`
	Max int `yaml:"max,omitempty" mapstructure:"max"`
}

// DaemonConfig controls the local Xiron Engine daemon.
//
// Daemon plumbing is engine-level configuration: it is rejected from project
// configuration files (xiron.config.*), because users address the project
// runtime through `xiron`, not through socket paths and PID files. The keys
// remain readable on Config because command-line overrides (--remote,
// --engine-path) and the machine-level global file still populate them during
// the transition to the project runtime.
type DaemonConfig struct {
	// Endpoint, when non-empty, selects a remote Xiron Engine over its
	// daemon/socket. An empty value means the local Unix socket daemon.
	Endpoint string `yaml:"endpoint,omitempty" mapstructure:"endpoint"`

	// Socket is the local Unix socket the daemon listens on.
	Socket string `yaml:"socket,omitempty" mapstructure:"socket"`

	// EnginePath overrides the daemon binary path.
	EnginePath string `yaml:"enginePath,omitempty" mapstructure:"enginePath"`

	// PIDFile is where the daemon records its process id.
	PIDFile string `yaml:"pidFile,omitempty" mapstructure:"pidFile"`
}

// StorageConfig selects the storage driver and its root directory.
//
// Storage is internal: Xiron manages it and it cannot be set from a
// configuration file. It remains on Config only so the daemon bootstrap can
// derive its data directory and forward the selected driver to the runtime.
type StorageConfig struct {
	// Provider/Driver names a registered storage driver; "sqlite" is the default.
	Provider string `yaml:"provider" mapstructure:"provider"`
	Driver   string `yaml:"driver" mapstructure:"driver"`

	// Directory/Path is the driver's data directory. The storage implementation
	// decides the individual subdirectories (assemblies, instances, ...).
	Directory string `yaml:"directory" mapstructure:"directory"`
	Path      string `yaml:"path" mapstructure:"path"`

	// DSN is the PostgreSQL connection string. Must not be committed.
	DSN string `yaml:"dsn" mapstructure:"dsn"`
}

// against. A capability only declares `type`/`version`; the registry resolution
// assembly determines where the executor comes from.
type ExecutorsConfig struct {
	// Registries lists the registry providers Xiron can resolve executors
	// against.
	Registries []ExecutorRegistry `yaml:"registries,omitempty" mapstructure:"registries"`

	// LocalRoots lists additional project-local executor search roots,
	// resolved against the project root. The project's own ./xiron/executors
	// directory is always an implicit local root and does not need to be
	// listed here.
	LocalRoots []string `yaml:"localRoots,omitempty" mapstructure:"localRoots"`

	// StoreDir is the local installed executor directory. Defaults to
	// ~/.xiron/executors. Like storage, it is internal and rejected from
	// configuration files.
	StoreDir string `yaml:"storeDir,omitempty" mapstructure:"storeDir"`

	// DefaultRegistries is the ordered list of registry names a Requirement
	// uses when it declares no registries of its own. Defaults to ["local"].
	DefaultRegistries []string `yaml:"defaultRegistries,omitempty" mapstructure:"defaultRegistries"`
}

// DefaultStoreDir returns the store directory used when none is configured.
func DefaultStoreDir() string {
	if value := os.Getenv("XIRON_EXECUTOR_STORE"); value != "" {
		return value
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ".xiron/executors"
	}
	return filepath.Join(home, ".xiron", "executors")
}

// ProvidersConfig lists the registries Xiron can resolve provider artifacts
// against. A provider requirement declares name/version; the registry
// resolution determines where the provider artifact comes from. Providers are
// machine-global: unlike executor localRoots, there is no implicit
// project root.
type ProvidersConfig struct {
	// Registries lists the registry providers Xiron can resolve provider
	// artifacts against (github, local).
	Registries []ProviderRegistry `yaml:"registries,omitempty" mapstructure:"registries"`

	// LocalRoots lists machine-global provider search roots served by the
	// "local" registry.
	LocalRoots []string `yaml:"localRoots,omitempty" mapstructure:"localRoots"`

	// StoreDir is the local installed provider directory. Defaults to
	// ~/.xiron/providers. Like storage and executors.storeDir, it
	// is internal and rejected from configuration files.
	StoreDir string `yaml:"storeDir,omitempty" mapstructure:"storeDir"`

	// DefaultRegistries is the ordered list of registry names a provider
	// Requirement uses when it declares no registries of its own. Defaults
	// to ["local"].
	DefaultRegistries []string `yaml:"defaultRegistries,omitempty" mapstructure:"defaultRegistries"`
}

// DefaultProviderStoreDir returns the provider store directory used when
// none is configured.
func DefaultProviderStoreDir() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ".xiron/providers"
	}
	return filepath.Join(home, ".xiron", "providers")
}

// ProviderRegistry identifies a source of provider artifacts.
type ProviderRegistry struct {
	Name string `yaml:"name,omitempty" mapstructure:"name"`
	URL  string `yaml:"url,omitempty" mapstructure:"url"`
}

// ExecutorRegistry identifies a source of executor definitions.
type ExecutorRegistry struct {
	Name string `yaml:"name,omitempty" mapstructure:"name"`
	URL  string `yaml:"url"            mapstructure:"url"`
}

// InspectorConfig controls the inspector endpoint.
type InspectorConfig struct {
	Enabled bool   `yaml:"enabled,omitempty" mapstructure:"enabled"`
	Address string `yaml:"address,omitempty" mapstructure:"address"`
}

// DevConfig carries developer-experience options. Everything here has a
// sensible default and is optional to author.
type DevConfig struct {
	// MaxWorkers bounds how many local executor build commands may run at
	// once during `xiron build`. Defaults to 1 (sequential builds).
	MaxWorkers int `yaml:"maxWorkers,omitempty" mapstructure:"maxWorkers"`
}
