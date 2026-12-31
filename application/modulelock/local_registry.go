package modulelock

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/Masterminds/semver/v3"
)

const (
	LocalManifestFile                   = "xiron.module.json"
	LocalArchiveSuffix                  = ".xiron-module.tar.gz"
	maxLocalManifest                    = 4 << 20
	maxLocalArchive                     = 2 << 30
	maxLocalReleases                    = maxResolverCandidates
	maxLocalRegistryArchiveBytes  int64 = 1 << 30
	maxLocalRegistryManifestBytes int64 = 64 << 20
)

func localArchiveFile(moduleName string) string {
	return moduleName + LocalArchiveSuffix
}

type LocalRegistry struct {
	name string
	root string
}

func NewLocalRegistry(name, root string) (*LocalRegistry, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, errors.New("local Module registry name is required")
	}
	if strings.ContainsAny(name, "/\\\r\n\x00") {
		return nil, fmt.Errorf("invalid local Module registry name %q", name)
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("resolve local Module registry root: %w", err)
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return nil, fmt.Errorf("inspect local Module registry root: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, fmt.Errorf("local Module registry root is not a real directory")
	}
	return &LocalRegistry{name: name, root: abs}, nil
}

// ArchivePath returns the package archive for the exact release recorded in
// module. It checks registry provenance and revalidates the archive digest so
// callers cannot accidentally install a different version from the same root.
func (r *LocalRegistry) ArchivePath(ctx context.Context, id string, module Module) (string, error) {
	if ctx == nil {
		return "", errors.New("local Module registry context is nil")
	}
	if r == nil || r.root == "" {
		return "", errors.New("local Module registry is not initialized")
	}
	if err := ValidateID(id); err != nil {
		return "", err
	}
	version, versionErr := semver.StrictNewVersion(module.Version)
	if versionErr != nil || version.String() != module.Version {
		return "", fmt.Errorf("%w: invalid locked local Module version %q", ErrInvalidLock, module.Version)
	}
	expectedIdentity := "local:" + r.name + "/" + id + "@" + module.Version
	if module.Source.Type != "local" || module.Source.Identity != expectedIdentity {
		return "", fmt.Errorf("%w: Module %s@%s does not belong to local registry %q", ErrInvalidLock, id, module.Version, r.name)
	}
	scope, name, _ := strings.Cut(strings.TrimPrefix(id, "@"), "/")
	registryRoot, err := openLocalRegistryRoot(r.root)
	if err != nil {
		return "", err
	}
	defer registryRoot.Close()
	releaseRoot, err := openLocalDirectoryChain(registryRoot, "@"+scope, name, module.Version)
	if err != nil {
		return "", err
	}
	defer releaseRoot.Close()
	archiveName := localArchiveFile(name)
	digest, err := digestBoundedRegularFileFromRoot(ctx, releaseRoot, archiveName, maxLocalArchive)
	if err != nil {
		return "", err
	}
	if "sha256:"+digest != module.Archive.SHA256 {
		return "", fmt.Errorf("%w: local Module archive %s@%s changed since lock resolution", ErrIntegrityConflict, id, module.Version)
	}
	return filepath.Join(r.root, "@"+scope, name, module.Version, archiveName), nil
}

func requireLocalDirectory(path, description string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("unsafe local Module %s directory %s", description, path)
	}
	return nil
}

func (r *LocalRegistry) Name() string {
	if r == nil {
		return ""
	}
	return r.name
}

type localModuleManifest struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name        string `json:"name"`
		Version     string `json:"version"`
		Description string `json:"description,omitempty"`
		License     string `json:"license,omitempty"`
	} `json:"metadata"`
	Types           string            `json:"types,omitempty"`
	DefaultExecutor string            `json:"defaultExecutor,omitempty"`
	Dependencies    map[string]string `json:"dependencies,omitempty"`
	Exports         map[string]struct {
		Input     json.RawMessage `json:"input"`
		Output    json.RawMessage `json:"output"`
		Executor  string          `json:"executor,omitempty"`
		Operation string          `json:"operation,omitempty"`
	} `json:"exports"`
	Executors map[string]struct {
		Source    string          `json:"source,omitempty"`
		Build     json.RawMessage `json:"build,omitempty"`
		Artifact  string          `json:"artifact,omitempty"`
		Artifacts map[string]struct {
			Path    string `json:"path"`
			SHA256  string `json:"sha256"`
			WASIABI string `json:"wasiAbi,omitempty"`
		} `json:"artifacts,omitempty"`
		Launcher json.RawMessage `json:"launcher,omitempty"`
		Runtime  struct {
			Kind       string `json:"kind"`
			Protocol   string `json:"protocol"`
			Transport  string `json:"transport"`
			Entrypoint string `json:"entrypoint"`
		} `json:"runtime,omitempty"`
		Environment map[string]string `json:"environment,omitempty"`
	} `json:"executors"`
}

func requireCandidateDirectory(path, description, id string) error {
	if err := requireLocalDirectory(path, description); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s", ErrRegistryNotFound, id)
		}
		return fmt.Errorf("unsafe local Module %s path for %s: %w", description, id, err)
	}
	return nil
}

type localArchiveBudgetKey struct{}
type localManifestBudgetKey struct{}

type localManifestBudget struct {
	mu        sync.Mutex
	remaining int64
}

func newLocalManifestBudget(limit int64) *localManifestBudget {
	return &localManifestBudget{remaining: limit}
}

func (b *localManifestBudget) remainingBytes() int64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.remaining
}

func (b *localManifestBudget) consume(bytes int64) bool {
	if b == nil || bytes < 0 {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if bytes > b.remaining {
		return false
	}
	b.remaining -= bytes
	return true
}

type localArchiveBudget struct {
	mu        sync.Mutex
	remaining int64
}

func newLocalArchiveBudget(limit int64) *localArchiveBudget {
	return &localArchiveBudget{remaining: limit}
}

func (b *localArchiveBudget) remainingBytes() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.remaining
}

func (b *localArchiveBudget) consume(bytes int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.remaining -= bytes
	if b.remaining < 0 {
		b.remaining = 0
	}
}

func (r *LocalRegistry) Candidates(ctx context.Context, id string) ([]Candidate, error) {
	if ctx == nil {
		return nil, errors.New("local Module registry context is nil")
	}
	budget, ok := ctx.Value(localArchiveBudgetKey{}).(*localArchiveBudget)
	if !ok || budget == nil {
		budget = newLocalArchiveBudget(maxLocalRegistryArchiveBytes)
	}
	manifestBudget, ok := ctx.Value(localManifestBudgetKey{}).(*localManifestBudget)
	if !ok || manifestBudget == nil {
		manifestBudget = newLocalManifestBudget(maxLocalRegistryManifestBytes)
	}
	return r.candidatesWithSharedBudgets(ctx, id, budget, manifestBudget)
}

func (r *LocalRegistry) candidatesWithArchiveBudget(ctx context.Context, id string, archiveBudget int64) ([]Candidate, error) {
	if archiveBudget <= 0 {
		return nil, fmt.Errorf("%w: local Module archive budget must be positive", ErrResolutionLimit)
	}
	return r.candidatesWithSharedBudgets(ctx, id, newLocalArchiveBudget(archiveBudget), newLocalManifestBudget(maxLocalRegistryManifestBytes))
}

func (r *LocalRegistry) candidatesWithSharedArchiveBudget(ctx context.Context, id string, budget *localArchiveBudget) ([]Candidate, error) {
	return r.candidatesWithSharedBudgets(ctx, id, budget, newLocalManifestBudget(maxLocalRegistryManifestBytes))
}

func (r *LocalRegistry) candidatesWithSharedBudgets(ctx context.Context, id string, budget *localArchiveBudget, manifestBudget *localManifestBudget) ([]Candidate, error) {
	if budget == nil || manifestBudget == nil {
		return nil, fmt.Errorf("%w: local Module resource budget is unavailable", ErrResolutionLimit)
	}
	if ctx == nil {
		return nil, errors.New("local Module registry context is nil")
	}
	if r == nil || r.root == "" {
		return nil, errors.New("local Module registry is not initialized")
	}
	if err := ValidateID(id); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	scope, name, _ := strings.Cut(strings.TrimPrefix(id, "@"), "/")
	registryRoot, err := openLocalRegistryRoot(r.root)
	if err != nil {
		return nil, fmt.Errorf("inspect local Module registry root: %w", err)
	}
	defer registryRoot.Close()
	moduleRoot, err := openLocalDirectoryChain(registryRoot, "@"+scope, name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrRegistryNotFound, id)
		}
		return nil, err
	}
	defer moduleRoot.Close()
	directory, err := moduleRoot.Open(".")
	if err != nil {
		return nil, err
	}
	entries, err := directory.ReadDir(maxLocalReleases + 1)
	closeErr := directory.Close()
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if len(entries) > maxLocalReleases {
		return nil, fmt.Errorf("%w: local Module %s has more than %d release directories", ErrResolutionLimit, id, maxLocalReleases)
	}
	var candidates []Candidate
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		version := entry.Name()
		parsed, err := semver.StrictNewVersion(version)
		if err != nil || parsed.String() != version {
			continue
		}
		releaseRoot, err := openLocalDirectoryChain(moduleRoot, version)
		if err != nil {
			return nil, err
		}
		manifestRemaining := manifestBudget.remainingBytes()
		if manifestRemaining <= 0 {
			_ = releaseRoot.Close()
			return nil, fmt.Errorf("%w: local Module %s aggregate manifest metadata budget exhausted", ErrResolutionLimit, id)
		}
		manifestInfo, manifestStatErr := releaseRoot.Lstat(LocalManifestFile)
		manifestLimit := min(maxLocalManifest, manifestRemaining)
		if manifestStatErr == nil && manifestInfo.Mode().IsRegular() {
			// Reserve the observed file size before reading. This keeps concurrent
			// registry queries from each allocating against the same remaining budget.
			manifestLimit = manifestInfo.Size()
			if manifestLimit > maxLocalManifest {
				_ = releaseRoot.Close()
				return nil, fmt.Errorf("%w: local Module %s manifest exceeds %d bytes", ErrResolutionLimit, id, maxLocalManifest)
			}
			if !manifestBudget.consume(manifestLimit) {
				_ = releaseRoot.Close()
				return nil, fmt.Errorf("%w: local Module %s aggregate manifest metadata exceeds %d bytes", ErrResolutionLimit, id, maxLocalRegistryManifestBytes)
			}
		}
		manifestBytes, err := readBoundedRegularFileFromRoot(releaseRoot, LocalManifestFile, manifestLimit)
		if err != nil {
			_ = releaseRoot.Close()
			return nil, fmt.Errorf("read local Module %s@%s manifest: %w", id, version, err)
		}
		remaining := budget.remainingBytes()
		if remaining <= 0 {
			_ = releaseRoot.Close()
			return nil, fmt.Errorf("%w: local Module %s aggregate archive verification budget exhausted", ErrResolutionLimit, id)
		}
		archiveDigest, bytesRead, digestErr := digestBoundedRegularFileFromRootWithBudget(ctx, releaseRoot, localArchiveFile(name), min(maxLocalArchive, remaining))
		budget.consume(bytesRead)
		closeErr := releaseRoot.Close()
		if digestErr != nil {
			if bytesRead > remaining {
				return nil, fmt.Errorf("%w: local Module %s aggregate archive verification budget exhausted", ErrResolutionLimit, id)
			}
			return nil, fmt.Errorf("digest local Module archive %s@%s: %w", id, version, digestErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("close local Module %s@%s release root: %w", id, version, closeErr)
		}
		var manifest localModuleManifest
		decoder := json.NewDecoder(strings.NewReader(string(manifestBytes)))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&manifest); err != nil {
			return nil, fmt.Errorf("decode local Module %s@%s: %w", id, version, err)
		}
		if manifest.APIVersion != "xiron/module/v1" || manifest.Kind != "module" ||
			manifest.Metadata.Name != id || manifest.Metadata.Version != version ||
			len(manifest.Exports) == 0 || len(manifest.Executors) == 0 {
			return nil, fmt.Errorf("%w: local Module manifest identity or required metadata mismatch for %s@%s", ErrInvalidLock, id, version)
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			return nil, fmt.Errorf("%w: trailing JSON content in %s@%s", ErrInvalidLock, id, version)
		}
		if manifest.Dependencies == nil {
			manifest.Dependencies = map[string]string{}
		}
		manifestSum := sha256.Sum256(manifestBytes)
		module := Module{
			Version:      version,
			Source:       Source{Type: "local", Identity: "local:" + r.name + "/" + id + "@" + version},
			Archive:      Digest{SHA256: "sha256:" + archiveDigest},
			Manifest:     Digest{SHA256: "sha256:" + hex.EncodeToString(manifestSum[:])},
			Dependencies: manifest.Dependencies,
			Executors:    make(map[string]Executor, len(manifest.Executors)),
		}
		for executorID, raw := range manifest.Executors {
			if len(raw.Artifacts) == 0 {
				return nil, fmt.Errorf("%w: local Module %s@%s Executor %s has no packaged artifacts", ErrInvalidLock, id, version, executorID)
			}
			if raw.Runtime.Protocol != "xiron/executor/v1" ||
				(raw.Runtime.Kind != "process" && raw.Runtime.Kind != "wasm") ||
				(raw.Runtime.Transport != "stdio-json" && raw.Runtime.Transport != "grpc") ||
				raw.Runtime.Entrypoint == "" ||
				(raw.Runtime.Kind == "wasm" && raw.Runtime.Transport != "stdio-json") ||
				(raw.Runtime.Transport == "grpc" && raw.Runtime.Kind != "process") {
				return nil, fmt.Errorf("%w: local Module %s@%s Executor %s has invalid runtime contract", ErrInvalidLock, id, version, executorID)
			}
			artifacts := make(map[string]string, len(raw.Artifacts))
			for target, artifact := range raw.Artifacts {
				if !targetPattern.MatchString(target) || !validDigest(artifact.SHA256) ||
					artifact.Path == "" || strings.Contains(artifact.Path, "\\") ||
					strings.HasPrefix(artifact.Path, "/") || !filepath.IsLocal(filepath.FromSlash(artifact.Path)) {
					return nil, fmt.Errorf("%w: local Module %s@%s Executor %s has invalid artifact %q", ErrInvalidLock, id, version, executorID, target)
				}
				artifacts[target] = artifact.SHA256
			}
			module.Executors[executorID] = Executor{Protocol: raw.Runtime.Protocol, Runtime: raw.Runtime.Kind, Artifacts: artifacts}
		}
		candidates = append(candidates, Candidate{Module: module})
	}
	if len(candidates) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrRegistryNotFound, id)
	}
	return candidates, nil
}

func openLocalRegistryRoot(path string) (*os.Root, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, errors.New("local Module registry root is not a real directory")
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	opened, err := root.Stat(".")
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	if !os.SameFile(info, opened) {
		_ = root.Close()
		return nil, errors.New("local Module registry root changed while opening")
	}
	return root, nil
}

func openLocalDirectoryChain(root *os.Root, components ...string) (*os.Root, error) {
	current, err := root.OpenRoot(".")
	if err != nil {
		return nil, err
	}
	for _, component := range components {
		if component == "" || component == "." || component == ".." || !filepath.IsLocal(component) || filepath.Base(component) != component {
			_ = current.Close()
			return nil, errors.New("invalid local Module registry path component")
		}
		info, err := current.Lstat(component)
		if err != nil {
			_ = current.Close()
			return nil, err
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			_ = current.Close()
			return nil, errors.New("unsafe local Module registry directory component")
		}
		next, err := current.OpenRoot(component)
		if err != nil {
			_ = current.Close()
			return nil, err
		}
		opened, err := next.Stat(".")
		if err != nil || !os.SameFile(info, opened) {
			_ = next.Close()
			_ = current.Close()
			if err != nil {
				return nil, err
			}
			return nil, errors.New("local Module registry directory changed while opening")
		}
		_ = current.Close()
		current = next
	}
	return current, nil
}

func digestBoundedRegularFileFromRoot(ctx context.Context, root *os.Root, name string, limit int64) (string, error) {
	digest, _, err := digestBoundedRegularFileFromRootWithBudget(ctx, root, name, limit)
	return digest, err
}

func digestBoundedRegularFileFromRootWithBudget(ctx context.Context, root *os.Root, name string, limit int64) (string, int64, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return "", 0, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return "", 0, errors.New("archive is not a bounded regular file")
	}
	if info.Size() > limit {
		return "", info.Size(), fmt.Errorf("archive exceeds %d bytes", limit)
	}
	file, err := root.Open(name)
	if err != nil {
		return "", 0, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return "", 0, err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		return "", 0, errors.New("archive changed while opening")
	}
	hash := sha256.New()
	n, err := io.Copy(hash, &contextReader{ctx: ctx, reader: io.LimitReader(file, limit+1)})
	if err != nil {
		return "", n, err
	}
	if n > limit {
		return "", n, fmt.Errorf("archive exceeds %d bytes", limit)
	}
	return hex.EncodeToString(hash.Sum(nil)), n, nil
}

func readBoundedRegularFile(path string, limit int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, fmt.Errorf("file is not a bounded regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		return nil, errors.New("file changed while opening")
	}
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("file exceeds %d bytes", limit)
	}
	return data, nil
}

func digestBoundedRegularFile(ctx context.Context, path string, limit int64) (string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Size() > limit {
		return "", errors.New("archive is not a bounded regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return "", err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		return "", errors.New("archive changed while opening")
	}
	hash := sha256.New()
	reader := &contextReader{ctx: ctx, reader: io.LimitReader(file, limit+1)}
	n, err := io.Copy(hash, reader)
	if err != nil {
		return "", err
	}
	if n > limit {
		return "", fmt.Errorf("archive exceeds %d bytes", limit)
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}
