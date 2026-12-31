package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/xiron-runtime/xiron/runtime/internal/api"
	"github.com/xiron-runtime/xiron/runtime/internal/assembly"
	"github.com/xiron-runtime/xiron/runtime/internal/execution"
	"github.com/xiron-runtime/xiron/runtime/internal/execution/engine"
	"github.com/xiron-runtime/xiron/runtime/internal/instance"
	"github.com/xiron-runtime/xiron/runtime/internal/invoke"
	"github.com/xiron-runtime/xiron/runtime/internal/planner"
	"github.com/xiron-runtime/xiron/runtime/internal/plugin"
	"github.com/xiron-runtime/xiron/runtime/internal/resolver"
	"github.com/xiron-runtime/xiron/runtime/internal/runtimeconfig"
	"github.com/xiron-runtime/xiron/runtime/internal/storage"
	_ "github.com/xiron-runtime/xiron/runtime/internal/storage/postgres"
	_ "github.com/xiron-runtime/xiron/runtime/internal/storage/sqlite"
	"github.com/xiron-runtime/xiron/shared/types/apitoken"
	"github.com/xiron-runtime/xiron/shared/types/builtins"
	core "github.com/xiron-runtime/xiron/shared/types/core"
	"github.com/xiron-runtime/xiron/shared/types/projectruntime"
	"github.com/xiron-runtime/xiron/shared/version"
)

// capabilityRuntimeShutdownTimeout bounds the final close of the capability
// runtime backends, so a backend that hangs on shutdown cannot keep the daemon
// alive indefinitely.
const capabilityRuntimeShutdownTimeout = 10 * time.Second

func main() {
	var (
		port                   string
		socket                 string
		workers                int
		dataDir                string
		storageDriver          string
		storagePath            string
		storageDSN             string
		durability             string
		tokenArg               string
		detachedDrainTimeout   time.Duration
		executorStore          string
		showVer                bool
		invokeMode             bool
		projectMode            bool
		projectRoot            string
		host                   string
		builtinPolicyArg       string
		retentionMaxAge        string
		retentionMaxPerVersion int
		waitDeadlinePolicy     string
		executionMaxLifetime   string
		timerPollInterval      string
		timerPollBatchSize     int
	)

	flag.StringVar(&port, "port", "", "TCP address for the Xiron Engine API; empty disables TCP (default: Unix socket only)")
	flag.StringVar(&socket, "socket", defaultSocket(), "Unix socket for local CLI clients; empty disables Unix socket")
	flag.IntVar(&workers, "workers", 8, "capability runtime worker count")
	flag.StringVar(&dataDir, "data-dir", defaultDataDir(), "persistent data directory")
	flag.StringVar(&storageDriver, "storage-driver", defaultStorageDriver(), "storage backend driver (default: sqlite)")
	flag.StringVar(&storagePath, "storage-path", "", "storage path override (sqlite)")
	flag.StringVar(&storageDSN, "storage-dsn", envValue("XIRON_DATABASE_URL"), "storage DSN (postgres)")
	flag.StringVar(&durability, "durability", "", "execution durability mode: none, history, or durable (default: from config)")
	flag.StringVar(&tokenArg, "token", "", "API token for authenticating requests; empty loads the token from the socket's token file")
	flag.DurationVar(&detachedDrainTimeout, "detached-drain-timeout", engine.DefaultDetachedDrainTimeout, "how long detached capability work may run after the daemon begins shutting down")
	flag.StringVar(&executorStore, "executor-store", defaultExecutorStore(), "executor store directory for resolving installed artifacts")
	flag.StringVar(&executorStore, "capability-runtime-store", defaultExecutorStore(), "deprecated alias for --executor-store")
	flag.BoolVar(&showVer, "version", false, "print the Xiron Engine version and exit")
	flag.BoolVar(&invokeMode, "invoke", false, "one-shot direct invocation: read an InvokeRequest from stdin and write an InvokeResponse to stdout")
	flag.BoolVar(&projectMode, "project", false, "run in project runtime mode (foreground, loopback TCP, auto port)")
	flag.StringVar(&projectRoot, "project-root", "", "project root directory (required with --project)")
	flag.StringVar(&host, "host", "127.0.0.1", "host interface to bind to in project mode (default: 127.0.0.1)")
	flag.StringVar(&builtinPolicyArg, "builtin-policy", "", "JSON policy bounding the built-in Xiron operations (xiron:core:*)")
	flag.StringVar(&retentionMaxAge, "retention-max-age", "", "minimum age of a superseded assembly artifact before garbage collection, e.g. 168h (default: keep all)")
	flag.IntVar(&retentionMaxPerVersion, "retention-max-artifacts-per-version", 0, "maximum assembly artifacts retained per version (default: keep all)")
	flag.StringVar(&waitDeadlinePolicy, "wait-deadline-policy", core.DefaultWaitDeadlinePolicy, "action when a wait deadline passes: fail, cancel, or continue")
	flag.StringVar(&executionMaxLifetime, "execution-max-lifetime", core.DefaultExecutionMaxLifetime.String(), "maximum lifetime of an execution, e.g. 720h (default: 30 days; 0 disables)")
	flag.StringVar(&timerPollInterval, "timer-poll-interval", core.DefaultTimerPollInterval.String(), "due-timer poll interval")
	flag.IntVar(&timerPollBatchSize, "timer-poll-batch-size", core.DefaultTimerPollBatchSize, "maximum due timers claimed per poll")
	flag.Parse()

	// Environment variables supply defaults, but an explicitly parsed flag is a
	// stronger signal and must not be overwritten. Visit reports only flags the
	// caller actually set, so the two layers keep their intended precedence.
	explicit := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	storageDriver = envUnlessSet(explicit["storage-driver"], storageDriver, "XIRON_STORAGE_DRIVER")
	storageDSN = envUnlessSet(explicit["storage-dsn"], storageDSN, "XIRON_DATABASE_URL")
	durability = envUnlessSet(explicit["durability"], durability, "XIRON_EXECUTION_DURABILITY")
	retentionMaxAge = envUnlessSet(explicit["retention-max-age"], retentionMaxAge, "XIRON_RETENTION_MAX_AGE")
	waitDeadlinePolicy = envUnlessSet(explicit["wait-deadline-policy"], waitDeadlinePolicy, "XIRON_WAIT_DEADLINE_POLICY")
	executionMaxLifetime = envUnlessSet(explicit["execution-max-lifetime"], executionMaxLifetime, "XIRON_EXECUTION_MAX_LIFETIME")
	timerPollInterval = envUnlessSet(explicit["timer-poll-interval"], timerPollInterval, "XIRON_TIMER_POLL_INTERVAL")
	if !explicit["retention-max-artifacts-per-version"] {
		if override := envValue("XIRON_RETENTION_MAX_ARTIFACTS_PER_VERSION"); override != "" {
			parsed, parseErr := strconv.Atoi(override)
			if parseErr != nil {
				log.Fatalf("parse XIRON_RETENTION_MAX_ARTIFACTS_PER_VERSION: %v", parseErr)
			}
			retentionMaxPerVersion = parsed
		}
	}
	if !explicit["timer-poll-batch-size"] {
		if override := envValue("XIRON_TIMER_POLL_BATCH_SIZE"); override != "" {
			parsed, parseErr := strconv.Atoi(override)
			if parseErr != nil {
				log.Fatalf("parse XIRON_TIMER_POLL_BATCH_SIZE: %v", parseErr)
			}
			timerPollBatchSize = parsed
		}
	}

	if showVer {
		fmt.Println(version.String())
		return
	}

	// The built-in capability policy is resolved once, at the process boundary:
	// the policy may arrive from a project configuration over the command line,
	// and it is resolved against the ceilings compiled into this binary so a
	// policy that arrived from outside cannot widen what a capability reaches.
	builtinPolicy, err := resolveBuiltinPolicy(builtinPolicyArg)
	if err != nil {
		log.Fatalf("resolve built-in capability policy: %v", err)
	}

	// Direct invocation mode: host a single installed Capability Runtime for one
	// execution and exit. No storage, assemblies, or API are involved.
	if invokeMode {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := invoke.Run(ctx, executorStore, builtinPolicy, os.Stdin, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	// Validate the durability mode once, at the process boundary, so both
	// launch paths agree on the accepted values and the effective mode.
	durability, err = core.NormalizeDurability(durability)
	if err != nil {
		log.Fatal(err)
	}

	// Resolve the deployment's wait/timer policy once, at the process boundary,
	// so an invalid value stops startup instead of reaching the host as a
	// partially applied bound. Consuming it (timer polling, deadline
	// enforcement) is the host's responsibility, not this configuration seam.
	executionPolicy, err := runtimeconfig.ResolveExecutionPolicy(runtimeconfig.ExecutionPolicyInput{
		WaitDeadlinePolicy: waitDeadlinePolicy,
		MaxLifetime:        executionMaxLifetime,
		TimerPollInterval:  timerPollInterval,
		TimerPollBatchSize: timerPollBatchSize,
	})
	if err != nil {
		log.Fatalf("resolve execution policy: %v", err)
	}
	slog.Info("effective execution policy",
		slog.String("waitDeadlinePolicy", executionPolicy.WaitDeadlinePolicy),
		slog.Duration("maxLifetime", executionPolicy.MaxLifetime),
		slog.Duration("timerPollInterval", executionPolicy.TimerPollInterval),
		slog.Int("timerPollBatchSize", executionPolicy.TimerPollBatchSize),
	)

	// Project mode: run as a foreground project runtime with auto port allocation
	// and discovery metadata.
	if projectMode {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		runProjectMode(ctx, host, port, projectRoot, workers, dataDir, storageDriver, storagePath, storageDSN, durability, retentionMaxAge, retentionMaxPerVersion, executorStore, detachedDrainTimeout, tokenArg, builtinPolicy, executionPolicy)
		return
	}

	// Traditional daemon mode (global Unix socket or explicit TCP)
	// A TCP listener is reachable by anything that can route to this host, so it
	// is refused outright unless an API token is in force. Serving the assembly
	// registration, instance, and execution API without a credential over TCP
	// would let a remote caller run arbitrary executors.
	token, generatedTokenFile, err := resolveAPIToken(tokenArg, socket)
	if err != nil {
		log.Fatalf("resolve api token: %v", err)
	}
	if port != "" && token == "" {
		// Name only the sources resolveAPIToken actually reads. XIRON_API_TOKEN
		// authenticates clients and is never consulted by the daemon, so telling
		// an operator to set it here would send them down a path that cannot work.
		log.Fatal("refusing to listen on TCP " + port + " without an API token; pass --token, or point XIRON_API_TOKEN_FILE at a file holding one")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	plugin.SetStoreRoot(executorStore)

	storePath := dataDir
	if storagePath != "" {
		storePath = storagePath
	}
	if storageDriver == "" || storageDriver == "sqlite" {
		if err := os.MkdirAll(storePath, 0o755); err != nil {
			log.Fatalf("create data directory %s: %v", storePath, err)
		}
	}

	store, err := openRuntimeStore(ctx, storage.Config{Driver: storageDriver, DataDir: storePath, Path: storePath, DSN: storageDSN}, durability)
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	assemblies := assembly.NewRepository(store)
	if err := pruneAssemblies(ctx, store, assemblies, retentionMaxAge, retentionMaxPerVersion); err != nil {
		log.Fatalf("prune assembly artifacts: %v", err)
	}

	celCompiler, err := resolver.NewCELCompiler(resolver.DefaultCELConfig())
	if err != nil {
		log.Fatalf("init cel compiler: %v", err)
	}
	compiler, err := planner.NewCompiler(celCompiler)
	if err != nil {
		log.Fatalf("init planner: %v", err)
	}

	inst, err := instance.NewManager(ctx, workers, detachedDrainTimeout, store, assemblies,
		instance.WithBuiltinPolicy(builtinPolicy),
		instance.WithDurability(durability),
		instance.WithExecutionPolicy(executionPolicy),
		instance.WithOwnerRole(storage.OwnerRoleDaemon))
	if err != nil {
		log.Fatalf("init instance manager: %v", err)
	}
	srv := api.NewServer(inst, assemblies, compiler, token)

	type listenerEntry struct {
		name string
		l    net.Listener
	}

	var listeners []listenerEntry

	if port != "" {
		l, err := net.Listen("tcp", port)
		if err != nil {
			log.Fatalf("listen on %s: %v", port, err)
		}
		listeners = append(listeners, listenerEntry{"tcp", l})
		fmt.Printf("Xiron Engine listening on %s\n", port)
	}

	if socket != "" {
		// The socket directory holds the API token, so it is owner-only. A
		// token readable by other local users would provide no protection at
		// all, regardless of the socket's own permissions.
		if err := os.MkdirAll(filepath.Dir(socket), 0o700); err != nil {
			log.Fatalf("create socket directory: %v", err)
		}
		// A socket file outlives a crashed daemon and would make the next start
		// fail with "address already in use", so a leftover is cleared first.
		if err := os.Remove(socket); err != nil && !os.IsNotExist(err) {
			log.Fatalf("remove stale socket %s: %v", socket, err)
		}

		l, err := net.Listen("unix", socket)
		if err != nil {
			log.Fatalf("listen on unix socket %s: %v", socket, err)
		}
		if err := os.Chmod(socket, 0o600); err != nil {
			log.Fatalf("secure unix socket %s: %v", socket, err)
		}
		listeners = append(listeners, listenerEntry{"unix", l})
		fmt.Printf("Xiron Engine socket: %s\n", socket)
	}

	if len(listeners) == 0 {
		log.Fatal("at least one of --port or --socket must be configured")
	}

	errCh := make(chan error, len(listeners))
	for _, entry := range listeners {
		go func() {
			if err := srv.Serve(ctx, entry.l); err != nil && ctx.Err() == nil {
				errCh <- fmt.Errorf("%s server: %w", entry.name, err)
			}
		}()
	}

	select {
	case <-ctx.Done():
		for _, entry := range listeners {
			_ = entry.l.Close()
		}
		shutdownRuntimes(srv)
		// Close the local endpoints so the next daemon start finds no socket
		// file and no credential left behind by a process that no longer exists.
		if socket != "" {
			_ = os.Remove(socket)
		}
		if generatedTokenFile {
			_ = os.Remove(tokenPathFor(socket))
		}
	case err := <-errCh:
		for _, entry := range listeners {
			_ = entry.l.Close()
		}
		shutdownRuntimes(srv)
		log.Fatal(err)
	}
}

// shutdownRuntimes stops the live instances and then releases the capability
// runtime backends this process was hosting.
//
// The order matters. Stopping an instance is where it gives up the backend
// instance it used, so doing it first lets the backends release normally rather
// than being torn down from under a running execution. Closing the backends
// afterwards is what cleans up the state that has no per-instance handle at all:
// worker pools an instance failed to release, and the WASM backend's
// compiled-module cache and sandbox runtime.
//
// The context is already cancelled, so the close needs a deadline of its own to
// finish rather than being abandoned at the first cancellation.
func shutdownRuntimes(srv *api.Server) {
	srv.StopInstances()

	ctx, cancel := context.WithTimeout(context.Background(), capabilityRuntimeShutdownTimeout)
	defer cancel()
	if err := srv.Close(ctx); err != nil {
		slog.Warn("release execution owner lease", slog.String("error", err.Error()))
	}
	if err := plugin.CloseSharedRuntimes(ctx); err != nil {
		slog.Warn("close capability runtime backends", slog.String("error", err.Error()))
	}
}

// envUnlessSet applies an environment override only when the caller did not set
// the corresponding flag. Command-line values always have highest precedence.
func envUnlessSet(explicit bool, value, env string) string {
	if explicit {
		return value
	}
	if override := os.Getenv(env); override != "" {
		return override
	}
	return value
}

func envValue(env string) string {
	return os.Getenv(env)
}

// pruneAssemblies applies the configured retention policy once at startup.
// The policy is deliberately not applied during registration: replacing a
// version must never delete an artifact that a durable execution can still
// recover against.
func pruneAssemblies(ctx context.Context, store storage.Store, repo *assembly.Repository, maxAge string, maxPerVersion int) error {
	policy := assembly.RetentionPolicy{MaxArtifactsPerVersion: maxPerVersion}
	if strings.TrimSpace(maxAge) != "" {
		parsed, err := time.ParseDuration(maxAge)
		if err != nil {
			return fmt.Errorf("parse retention max age %q: %w", maxAge, err)
		}
		if parsed < 0 {
			return fmt.Errorf("retention max age must not be negative")
		}
		policy.MaxAge = parsed
	}
	if maxPerVersion < 0 {
		return fmt.Errorf("retention max artifacts per version must not be negative")
	}
	if !policy.Enabled() {
		return nil
	}

	referenced, err := execution.NewExecutionStore(store).ReferencedArtifactHashes(ctx)
	if err != nil {
		return fmt.Errorf("list referenced execution artifacts: %w", err)
	}
	result, err := repo.Prune(ctx, policy, referenced)
	if err != nil {
		return err
	}
	if result.Removed > 0 {
		slog.Info("pruned superseded assembly artifacts", slog.Int("removed", result.Removed))
	}
	return nil
}

// openRuntimeStore opens the configured backend and enforces the durability
// contract before the runtime advertises itself as ready. Both daemon and
// project launch paths use it so the check cannot diverge between them.
func openRuntimeStore(ctx context.Context, cfg storage.Config, durability string) (storage.Store, error) {
	store, err := storage.Open(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("init storage: %w", err)
	}
	if err := verifyDurableBackend(ctx, store, effectiveDriver(cfg.Driver), durability); err != nil {
		_ = store.Close()
		return nil, err
	}
	return store, nil
}

// verifyDurableBackend rejects a backend that cannot open a transaction when
// durable mode was requested. Durable execution depends on atomic transition
// writes, so discovering this at startup is preferable to failing mid-execution.
func verifyDurableBackend(ctx context.Context, store storage.Store, driver, durability string) error {
	if durability != core.DurabilityDurable {
		return nil
	}
	txCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := store.WithTx(txCtx, func(storage.Tx) error { return nil }); err != nil {
		return fmt.Errorf(
			"durable mode requires a transactional storage backend; the selected driver %q does not support transactions: %w",
			driver, err,
		)
	}
	return nil
}

func effectiveDriver(driver string) string {
	driver = strings.ToLower(strings.TrimSpace(driver))
	if driver == "" {
		return storage.DefaultDriver
	}
	return driver
}

// resolveBuiltinPolicy decodes the built-in capability policy the runtime was
// started with.
//
// The policy travels as JSON on the command line because the runtime is a
// separate process from the CLI. It is resolved against the ceilings compiled
// into this binary, so a policy that arrives over a transport it did not come
// from cannot widen what a capability may reach, and it is validated so a
// policy that cannot be applied stops the runtime instead of being ignored.
func resolveBuiltinPolicy(argument string) (builtins.Policy, error) {
	var policy builtins.Policy
	if strings.TrimSpace(argument) != "" {
		if err := json.Unmarshal([]byte(argument), &policy); err != nil {
			return builtins.Policy{}, fmt.Errorf("decode the built-in capability policy: %w", err)
		}
	}

	effective, err := builtins.Effective(policy)
	if err != nil {
		return builtins.Policy{}, err
	}
	if err := effective.Validate(); err != nil {
		return builtins.Policy{}, err
	}
	return effective, nil
}

// resolveAPIToken determines the token the API will require.
//
// The token is taken from the flag first, then from the token file beside the
// socket, and is generated when neither is present. Generating a token is
// preferable to running unauthenticated: it is the only way a socket-scoped
// daemon can protect the ability to run executors from other local
// processes without asking the operator to manage a secret. The returned
// boolean reports whether the token file was created by this call, so shutdown
// removes only a credential this process owns.
func resolveAPIToken(tokenArg, socket string) (string, bool, error) {
	if tokenArg != "" {
		return tokenArg, false, nil
	}
	if socket == "" {
		// TCP-only with no token: the caller refuses to start.
		return "", false, nil
	}

	path := tokenPathFor(socket)
	if existing, ok := apitoken.Read(path); ok {
		return existing, false, nil
	}

	generated, err := apitoken.Generate()
	if err != nil {
		return "", false, err
	}
	if err := apitoken.Write(path, generated); err != nil {
		return "", false, err
	}
	return generated, true, nil
}

// tokenPathFor returns the token file path for a socket, honoring an explicit
// Xiron override so an operator can keep the credential outside the socket directory.
func tokenPathFor(socket string) string {
	if override := os.Getenv(apitoken.EnvTokenFile); override != "" {
		return override
	}
	return apitoken.TokenFilePath(socket)
}

func defaultSocket() string {
	if value := envValue("XIRON_SOCKET"); value != "" {
		return value
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "/tmp/xiron/xiron-engine.sock"
	}
	return filepath.Join(home, ".xiron", "xiron-engine.sock")
}

func defaultStorageDriver() string {
	if value := envValue("XIRON_STORAGE_PROVIDER"); value != "" {
		return value
	}
	return storage.DefaultDriver
}

func defaultDataDir() string {
	if value := envValue("XIRON_DATA_DIR"); value != "" {
		return value
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "/tmp/xiron/data"
	}
	return filepath.Join(home, ".local", "share", "xiron")
}

func defaultExecutorStore() string {
	if value := envValue("XIRON_EXECUTOR_STORE"); value != "" {
		return value
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ".xiron/executors"
	}
	return filepath.Join(home, ".xiron", "executors")
}

// runProjectMode runs Xiron Engine as a foreground project runtime with auto port
// allocation and discovery metadata.
func runProjectMode(ctx context.Context, host, port, projectRoot string, workers int, dataDir, storageDriver, storagePath, storageDSN, durability, retentionMaxAge string, retentionMaxPerVersion int, executorStore string, detachedDrainTimeout time.Duration, tokenArg string, builtinPolicy builtins.Policy, executionPolicy runtimeconfig.ExecutionPolicy) {
	if projectRoot == "" {
		log.Fatal("--project-root is required when --project is set")
	}

	// Resolve the absolute project root
	absRoot, err := filepath.Abs(projectRoot)
	if err != nil {
		log.Fatalf("resolve project root: %v", err)
	}

	// The project root is the root the built-in executors are
	// confined to. The runtime knows the project it was started for, so it
	// states the root itself rather than trusting the one that arrived with
	// the policy.
	builtinPolicy.ProjectRoot = absRoot

	// Generate an API token for this project runtime
	token, err := generateProjectToken()
	if err != nil {
		log.Fatalf("generate api token: %v", err)
	}

	// Bind the runtime's listener. An empty port asks the OS for an available
	// one; the bound port is what gets published, never the requested one.
	listener, err := listenProject(host, port)
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()

	_, portStr, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		log.Fatalf("parse bound address: %v", err)
	}

	// Create data directory
	storePath := dataDir
	if storagePath != "" {
		storePath = storagePath
	}
	if storageDriver == "" || storageDriver == "sqlite" {
		if err := os.MkdirAll(storePath, 0o755); err != nil {
			log.Fatalf("create data directory %s: %v", storePath, err)
		}
	}

	// Open storage before publishing the discovery record. A runtime that
	// cannot initialize its durable state must not advertise itself as ready.
	store, err := openRuntimeStore(ctx, storage.Config{Driver: storageDriver, DataDir: storePath, Path: storePath, DSN: storageDSN}, durability)
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	// Each session publishes its own owner-only discovery record. The
	// execution-owner bit is updated when the store lease is acquired, lost, or
	// released, so clients can distinguish the owner from read-only frontends.
	session := projectruntime.New(host, portStr, absRoot, os.Getpid(), token)
	var sessionMu sync.Mutex
	published := false
	ownerStateChanged := func(isOwner bool) {
		sessionMu.Lock()
		defer sessionMu.Unlock()
		owner := isOwner
		session.ExecutionOwner = &owner
		if published {
			if err := projectruntime.Write(absRoot, session); err != nil {
				slog.Warn("update project runtime ownership record", slog.String("error", err.Error()))
			}
		}
	}

	plugin.SetStoreRoot(executorStore)

	assemblies := assembly.NewRepository(store)
	if err := pruneAssemblies(ctx, store, assemblies, retentionMaxAge, retentionMaxPerVersion); err != nil {
		log.Fatalf("prune assembly artifacts: %v", err)
	}

	celCompiler, err := resolver.NewCELCompiler(resolver.DefaultCELConfig())
	if err != nil {
		log.Fatalf("init cel compiler: %v", err)
	}
	compiler, err := planner.NewCompiler(celCompiler)
	if err != nil {
		log.Fatalf("init planner: %v", err)
	}

	inst, err := instance.NewManager(ctx, workers, detachedDrainTimeout, store, assemblies,
		instance.WithBuiltinPolicy(builtinPolicy),
		instance.WithDurability(durability),
		instance.WithExecutionPolicy(executionPolicy),
		instance.WithOwnerRole(storage.OwnerRoleProject),
		instance.WithOwnerStateChangeHandler(ownerStateChanged))
	if err != nil {
		log.Fatalf("init instance manager: %v", err)
	}
	srv := api.NewServer(inst, assemblies, compiler, token)

	// Publish only after the manager has resolved its initial lease state. A
	// failed publication must not leave a running runtime that clients cannot
	// discover or safely route to.
	isOwner := inst.IsExecutionOwner()
	sessionMu.Lock()
	session.ExecutionOwner = &isOwner
	if err := projectruntime.Write(absRoot, session); err != nil {
		sessionMu.Unlock()
		shutdownRuntimes(srv)
		log.Fatalf("write discovery record: %v", err)
	}
	published = true
	sessionMu.Unlock()

	// Print the canonical URL only after storage ownership and discovery are
	// ready for clients.
	fmt.Printf("Xiron project runtime started on http://%s:%s\n", host, portStr)
	fmt.Printf("Project root: %s\n", absRoot)
	fmt.Printf("Press Ctrl-C to stop\n")

	// Serve on the listener
	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(ctx, listener); err != nil && ctx.Err() == nil {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		shutdownRuntimes(srv)
		_ = projectruntime.Remove(absRoot, session.SessionID)
	case err := <-errCh:
		shutdownRuntimes(srv)
		_ = projectruntime.Remove(absRoot, session.SessionID)
		log.Fatal(err)
	}
}

// listenProject binds the project runtime's TCP listener. An empty port asks
// the OS for a free port and retaining that bound listener is what makes
// concurrent projects safe: the OS resolves the race instead of the process
// probing for a port and then racing to claim it.
func listenProject(host, port string) (net.Listener, error) {
	addr := host + ":" + port
	if port == "" {
		addr = host + ":0"
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", addr, err)
	}
	return listener, nil
}

// generateProjectToken generates a secure API token for a project runtime.
func generateProjectToken() (string, error) {
	token, err := apitoken.Generate()
	if err != nil {
		return "", err
	}
	return token, nil
}
