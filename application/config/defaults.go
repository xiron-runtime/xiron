package config

import (
	"github.com/xiron-runtime/xiron/shared/types/builtins"
	"github.com/xiron-runtime/xiron/shared/types/core"
)

// Defaults returns the built-in Xiron configuration.
//
// These values are compiled into Xiron and are the base of every effective
// configuration produced by Load. Lower layers (global, project, environment,
// CLI) override them.
func Defaults() Config {
	// The built-in limits default to the ceilings compiled into the runtime,
	// so the effective configuration states the limits that actually apply.
	// A project may lower them; it can never raise them.
	ceilings := builtins.DefaultPolicy()

	return Config{
		Lang: "typescript",

		Runtime: RuntimeConfig{
			Host: "localhost",
			Port: RuntimePort{Mode: RuntimePortAuto},
			Execution: ExecutionConfig{
				Mode:       "wait",
				Timeout:    "30m",
				Durability: DurabilityHistory,

				// Operational wait/timer policy. These defaults preserve
				// non-durable behavior: without a durable wait store the
				// deadline policy, maximum lifetime, and timer poller are inert.
				WaitDeadlinePolicy: core.DefaultWaitDeadlinePolicy,
				MaxLifetime:        core.DefaultExecutionMaxLifetime.String(),
				TimerPoll: TimerPollConfig{
					Interval:  core.DefaultTimerPollInterval.String(),
					BatchSize: core.DefaultTimerPollBatchSize,
				},
			},
			Workers: WorkerConfig{
				Min: 1,
				Max: 8,
			},
			DetachedDrainTimeout: "30s",
		},

		Daemon: DaemonConfig{
			Endpoint: "",
			Socket:   DefaultLocalSocket(),
			PIDFile:  DefaultPIDFile(),
		},

		Storage: StorageConfig{
			Provider:  "sqlite",
			Driver:    "sqlite",
			Directory: DefaultDataDir(),
			Path:      DefaultDataDir(),
		},
		Executors: ExecutorsConfig{
			StoreDir:          DefaultStoreDir(),
			DefaultRegistries: []string{"local"},
		},

		// Like executors, no provider registries are compiled in;
		// the default registry list is the fallback for requirements that
		// name none.
		Providers: ProvidersConfig{
			StoreDir:          DefaultProviderStoreDir(),
			DefaultRegistries: []string{"local"},
		},
		Modules: ModulesConfig{Dependencies: map[string]string{}},

		Inspector: InspectorConfig{
			Enabled: true,
			Address: "127.0.0.1:7433",
		},

		Dev: DevConfig{
			MaxWorkers: 1,
		},

		Builtins: BuiltinsConfig{
			Limits: BuiltinLimitsConfig{
				MaxCommandOutputBytes:   ceilings.MaxCommandOutputBytes,
				MaxHTTPRequestBodyBytes: ceilings.MaxHTTPRequestBodyBytes,
				MaxHTTPResponseBytes:    ceilings.MaxHTTPResponseBytes,
				MaxFileReadBytes:        ceilings.MaxFileReadBytes,
				MaxDirectoryEntries:     ceilings.MaxDirectoryEntries,
				DefaultTimeout:          ceilings.DefaultTimeout,
			},
		},
	}
}
