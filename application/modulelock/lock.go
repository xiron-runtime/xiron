// Package modulelock implements the xiron.modules.lock V1 contract.
package modulelock

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/Masterminds/semver/v3"
	"github.com/xiron-runtime/xiron/shared/runtimepin"
)

const (
	FileName               = "xiron.modules.lock"
	Kind                   = "module-lock"
	APIVersion             = "xiron/module-lock/v1"
	LockVersion            = 1
	maxLockBytes           = 16 << 20
	maxLockModules         = 4096
	maxLockDependencyEdges = 65536
)

var (
	ErrInvalidLock       = errors.New("invalid Module lock")
	ErrLockLimit         = errors.New("Module lock resource limit exceeded")
	ErrDependencyCycle   = errors.New("Module dependency cycle")
	ErrIntegrityConflict = errors.New("Module version has conflicting artifact identity")

	moduleIDPattern   = regexp.MustCompile(`^@[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?/[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?$`)
	executorIDPattern = regexp.MustCompile(`^[a-z][a-z0-9]*(?:[-_.][a-z0-9]+)*$`)
	targetPattern     = regexp.MustCompile(`^[a-z0-9]+(?:-[a-z0-9]+)+$`)
)

type Lock struct {
	APIVersion  string            `json:"apiVersion"`
	Kind        string            `json:"kind"`
	LockVersion int               `json:"lockVersion"`
	Project     *Project          `json:"project,omitempty"`
	Modules     map[string]Module `json:"modules"`
}

type Project struct {
	Name    string `json:"name,omitempty"`
	Version string `json:"version,omitempty"`
}

type Source struct {
	Type       string `json:"type"`
	Identity   string `json:"identity"`
	Repository string `json:"repository,omitempty"`
	Release    string `json:"release,omitempty"`
	Asset      string `json:"asset,omitempty"`
}

type Digest struct {
	SHA256 string `json:"sha256"`
}

type Executor struct {
	Protocol  string            `json:"protocol"`
	Runtime   string            `json:"runtime"`
	Artifacts map[string]string `json:"artifacts"`
}

type Module struct {
	Requested    string              `json:"requested"`
	Version      string              `json:"version"`
	Source       Source              `json:"source"`
	Registry     string              `json:"registry,omitempty"`
	Archive      Digest              `json:"archive"`
	Manifest     Digest              `json:"manifest"`
	Dependencies map[string]string   `json:"dependencies"`
	Executors    map[string]Executor `json:"executors"`
}

func New() Lock {
	return Lock{
		APIVersion:  APIVersion,
		Kind:        Kind,
		LockVersion: LockVersion,
		Modules:     map[string]Module{},
	}
}

func ValidateID(id string) error {
	if !moduleIDPattern.MatchString(id) {
		return fmt.Errorf("Module ID must use canonical @scope/name form: %q", id)
	}
	return nil
}

func validDigest(value string) bool {
	raw, ok := strings.CutPrefix(value, "sha256:")
	if !ok || len(raw) != sha256.Size*2 {
		return false
	}
	decoded, err := hex.DecodeString(raw)
	return err == nil && len(decoded) == sha256.Size && strings.ToLower(raw) == raw
}

func (l Lock) Validate() error {
	if l.APIVersion != APIVersion || l.Kind != Kind || l.LockVersion != LockVersion {
		return fmt.Errorf("%w: expected apiVersion=%s kind=%s lockVersion=%d", ErrInvalidLock, APIVersion, Kind, LockVersion)
	}
	if l.Modules == nil {
		return fmt.Errorf("%w: modules must be an object", ErrInvalidLock)
	}
	if len(l.Modules) > maxLockModules {
		return fmt.Errorf("%w: lock contains %d Modules; maximum is %d", ErrLockLimit, len(l.Modules), maxLockModules)
	}
	dependencyEdges := 0
	for _, module := range l.Modules {
		dependencyEdges += len(module.Dependencies)
		if dependencyEdges > maxLockDependencyEdges {
			return fmt.Errorf("%w: lock contains more than %d dependency edges", ErrLockLimit, maxLockDependencyEdges)
		}
	}

	for id, module := range l.Modules {
		if err := ValidateID(id); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidLock, err)
		}
		version, err := semver.StrictNewVersion(module.Version)
		if err != nil || version.String() != module.Version {
			return fmt.Errorf("%w: %s has invalid exact version %q", ErrInvalidLock, id, module.Version)
		}
		if strings.TrimSpace(module.Requested) == "" {
			return fmt.Errorf("%w: %s has no requested version constraint", ErrInvalidLock, id)
		}
		constraint, err := semver.NewConstraint(module.Requested)
		if err != nil {
			return fmt.Errorf("%w: %s has invalid requested constraint %q", ErrInvalidLock, id, module.Requested)
		}
		if !constraint.Check(version) {
			return fmt.Errorf("%w: %s version %s does not satisfy requested %s", ErrInvalidLock, id, module.Version, module.Requested)
		}
		if module.Source.Type != "github" && module.Source.Type != "local" && module.Source.Type != "oci" && module.Source.Type != "custom" {
			return fmt.Errorf("%w: %s has unsupported source type %q", ErrInvalidLock, id, module.Source.Type)
		}
		if strings.TrimSpace(module.Source.Identity) == "" || strings.ContainsAny(module.Source.Identity, "\r\n\x00") {
			return fmt.Errorf("%w: %s source identity is required", ErrInvalidLock, id)
		}
		if !validDigest(module.Archive.SHA256) || !validDigest(module.Manifest.SHA256) {
			return fmt.Errorf("%w: %s has invalid archive or manifest digest", ErrInvalidLock, id)
		}
		if module.Dependencies == nil || module.Executors == nil || len(module.Executors) == 0 {
			return fmt.Errorf("%w: %s must declare dependencies and at least one Executor", ErrInvalidLock, id)
		}
		for dependency, raw := range module.Dependencies {
			if err := ValidateID(dependency); err != nil {
				return fmt.Errorf("%w: %s dependency: %v", ErrInvalidLock, id, err)
			}
			if _, err := semver.NewConstraint(raw); err != nil {
				return fmt.Errorf("%w: %s dependency %s has invalid constraint %q", ErrInvalidLock, id, dependency, raw)
			}
		}
		for executorID, executor := range module.Executors {
			if !executorIDPattern.MatchString(executorID) {
				return fmt.Errorf("%w: %s has invalid Executor ID %q", ErrInvalidLock, id, executorID)
			}
			if executor.Protocol != "xiron/executor/v1" || (executor.Runtime != "process" && executor.Runtime != "wasm") || len(executor.Artifacts) == 0 {
				return fmt.Errorf("%w: %s Executor %s has invalid protocol, runtime, or empty artifacts", ErrInvalidLock, id, executorID)
			}
			for target, digest := range executor.Artifacts {
				if !targetPattern.MatchString(target) || !validDigest(digest) {
					return fmt.Errorf("%w: %s Executor %s has invalid target or digest %q", ErrInvalidLock, id, executorID, target)
				}
			}
		}
	}

	for id, module := range l.Modules {
		for dependency, raw := range module.Dependencies {
			selected, ok := l.Modules[dependency]
			if !ok {
				return fmt.Errorf("%w: %s requires %s %s, but it is not locked", ErrInvalidLock, id, dependency, raw)
			}
			constraint, _ := semver.NewConstraint(raw)
			version, _ := semver.StrictNewVersion(selected.Version)
			if !constraint.Check(version) {
				return fmt.Errorf("%w: %s requires %s %s, locked version is %s", ErrInvalidLock, id, dependency, raw, selected.Version)
			}
		}
	}

	state := make(map[string]uint8, len(l.Modules))
	stack := make([]string, 0, len(l.Modules))
	var visit func(string) error
	visit = func(id string) error {
		switch state[id] {
		case 1:
			start := 0
			for i, value := range stack {
				if value == id {
					start = i
					break
				}
			}
			cycle := append(append([]string{}, stack[start:]...), id)
			return fmt.Errorf("%w: %s", ErrDependencyCycle, strings.Join(cycle, " -> "))
		case 2:
			return nil
		}
		state[id] = 1
		stack = append(stack, id)
		dependencies := make([]string, 0, len(l.Modules[id].Dependencies))
		for dependency := range l.Modules[id].Dependencies {
			dependencies = append(dependencies, dependency)
		}
		sort.Strings(dependencies)
		for _, dependency := range dependencies {
			if err := visit(dependency); err != nil {
				return err
			}
		}
		stack = stack[:len(stack)-1]
		state[id] = 2
		return nil
	}
	ids := make([]string, 0, len(l.Modules))
	for id := range l.Modules {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if err := visit(id); err != nil {
			return err
		}
	}
	return nil
}

func (l Lock) CanonicalJSON() ([]byte, error) {
	if err := l.Validate(); err != nil {
		return nil, err
	}
	data, err := json.MarshalIndent(l, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encode Module lock: %w", err)
	}
	return append(data, '\n'), nil
}

func ReadFile(path string) (Lock, error) {
	pathInfo, err := os.Lstat(path)
	if err != nil {
		return Lock{}, err
	}
	if pathInfo.Mode()&os.ModeSymlink != 0 || !pathInfo.Mode().IsRegular() {
		return Lock{}, fmt.Errorf("%w: lock path is not a regular file", ErrInvalidLock)
	}
	file, err := os.Open(path)
	if err != nil {
		return Lock{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return Lock{}, err
	}
	if !info.Mode().IsRegular() || !os.SameFile(pathInfo, info) {
		return Lock{}, fmt.Errorf("%w: lock file changed while opening", ErrInvalidLock)
	}
	if info.Size() > maxLockBytes {
		return Lock{}, fmt.Errorf("%w: lock exceeds %d bytes", ErrInvalidLock, maxLockBytes)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxLockBytes+1))
	if err != nil {
		return Lock{}, err
	}
	if len(data) > maxLockBytes {
		return Lock{}, fmt.Errorf("%w: lock exceeds %d bytes", ErrInvalidLock, maxLockBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var lock Lock
	if err := decoder.Decode(&lock); err != nil {
		return Lock{}, fmt.Errorf("%w: decode: %v", ErrInvalidLock, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return Lock{}, fmt.Errorf("%w: trailing JSON content", ErrInvalidLock)
	}
	if err := lock.Validate(); err != nil {
		return Lock{}, err
	}
	return lock, nil
}

// Update serializes a project lockfile read-modify-write transaction across
// Xiron processes. The guard file is persistent and must never be unlinked.
// A failed mutation or validation leaves the previous lockfile untouched.
func Update(ctx context.Context, projectRoot string, mutate func(*Lock) error) error {
	if ctx == nil {
		return errors.New("Module lock update context is nil")
	}
	if mutate == nil {
		return errors.New("Module lock update callback is nil")
	}
	root, err := filepath.Abs(projectRoot)
	if err != nil {
		return fmt.Errorf("resolve project root: %w", err)
	}
	info, err := os.Lstat(root)
	if err != nil {
		return fmt.Errorf("inspect project root: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("project root is not a real directory: %s", root)
	}
	guardDir := filepath.Join(root, ".xiron")
	if err := os.MkdirAll(guardDir, 0o700); err != nil {
		return fmt.Errorf("create project lock directory: %w", err)
	}
	guardInfo, err := os.Lstat(guardDir)
	if err != nil {
		return fmt.Errorf("inspect project lock directory: %w", err)
	}
	if guardInfo.Mode()&os.ModeSymlink != 0 || !guardInfo.IsDir() {
		return fmt.Errorf("project lock path is not a real directory: %s", guardDir)
	}
	guard, err := runtimepin.Acquire(ctx, filepath.Join(guardDir, "modules.lock.guard"), runtimepin.Exclusive)
	if err != nil {
		return fmt.Errorf("lock project Module dependencies: %w", err)
	}
	defer guard.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	path := filepath.Join(root, FileName)
	lock, err := ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		lock = New()
	} else if err != nil {
		return err
	}
	if err := mutate(&lock); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := WriteFileAtomic(path, lock); err != nil {
		return fmt.Errorf("publish Module lock: %w", err)
	}
	return nil
}

func WriteFileAtomic(path string, lock Lock) error {
	data, err := lock.CanonicalJSON()
	if err != nil {
		return err
	}
	if existing, err := os.Lstat(path); err == nil {
		if existing.Mode()&os.ModeSymlink != 0 || !existing.Mode().IsRegular() {
			return fmt.Errorf("%w: refusing to replace a non-regular lock path", ErrInvalidLock)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return err
	}
	file, err := os.CreateTemp(directory, ".xiron-modules-*.tmp")
	if err != nil {
		return err
	}
	tmp := file.Name()
	defer os.Remove(tmp)
	if err := file.Chmod(0o644); err != nil {
		_ = file.Close()
		return err
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return replaceFile(tmp, path)
}
