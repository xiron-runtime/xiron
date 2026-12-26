package project

import (
	"context"
	"errors"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/xiron-runtime/xiron/application/internal/artifact"
	"github.com/xiron-runtime/xiron/shared/runtimepin"
	executorrt "github.com/xiron-runtime/xiron/shared/types/executor"
	"github.com/xiron-runtime/xiron/shared/types/protocol"
	providertypes "github.com/xiron-runtime/xiron/shared/types/provider"
)

const (
	xironDirectory      = ".xiron"
	buildRecordFile     = "build.json"
	buildsDirectory     = "builds"
	assembliesDirectory = "assemblies"
	manifestFile        = "manifest.json"
	currentPointerFile  = "current.json"
)

// BuildRecord is the persisted outcome of a successful `xiron build`.
// It is stored immutably under .xiron/builds/<fingerprint>/build.json.
// `xiron run` reads the current build via .xiron/current.json which points
// to the fingerprint of the active build.
//
// One project build holds the complete set of its Assemblies. Each Assembly
// carries its own build identity (its per-Assembly fingerprint, registered key,
// and frozen executor set) so a change to one Assembly does not
// rewrite the identity of the others.
type BuildRecord struct {
	// Fingerprint is the content hash of the project's authoring inputs at
	// build time (config file, every Assembly entry, project sources, local
	// executor roots).
	Fingerprint string `json:"fingerprint"`

	// BuiltAt is when the build completed.
	BuiltAt time.Time `json:"builtAt"`

	// Assemblies is the set of Assemblies produced by this build.
	Assemblies []AssemblyBuild `json:"assemblies"`

	// LegacyKey and LegacyExecutors are read-only compatibility fields
	// for build records written before a project could hold multiple
	// Assemblies. A record carrying them is migrated to a single AssemblyBuild
	// by LoadBuildRecord. They exist only to read an already-persisted record;
	// they are never written (nil is omitted). Removal condition: once 0.1.x
	// migration is complete and no pre-multi-Assembly build records remain.
	LegacyKey       *protocol.InstanceKey         `json:"key,omitempty"`
	LegacyExecutors []executorrt.ResolvedExecutor `json:"executors,omitempty"`
}

// AssemblyBuild is the build outcome of one named Assembly of a project.
type AssemblyBuild struct {
	// Name is the Assembly identity, unique within the project.
	Name string `json:"name"`

	// ManifestPath is the project-relative path of the Assembly's canonical
	// manifest artifact (.xiron/assemblies/<name>/manifest.json).
	ManifestPath string `json:"manifestPath"`

	// Fingerprint is the content hash of this Assembly's authoring inputs
	// (the project config, its own entry, and the shared project sources).
	Fingerprint string `json:"fingerprint"`

	// Key is the registered assembly key Xiron Engine assigned.
	Key protocol.InstanceKey `json:"key"`

	// Executors is the frozen executor set resolved and
	// installed for this Assembly's requirements. Empty when built-in only.
	Executors []executorrt.ResolvedExecutor `json:"executors,omitempty"`

	// ArtifactDigest is the SHA-256 digest of the canonical manifest retained
	// in the project artifact CAS for this immutable build.
	ArtifactDigest string `json:"artifactDigest,omitempty"`

	// Providers is the frozen provider identity set resolved from the
	// installed store for this Assembly's executor kinds. Empty
	// when only in-process built-in executors are used.
	Providers []providertypes.ResolvedProvider `json:"providers,omitempty"`
}

// FindAssembly returns the build entry for a named Assembly.
func (r BuildRecord) FindAssembly(name string) (AssemblyBuild, bool) {
	for _, a := range r.Assemblies {
		if a.Name == name {
			return a, true
		}
	}
	return AssemblyBuild{}, false
}

// CurrentPointer points to the currently active build fingerprint.
type CurrentPointer struct {
	Fingerprint string `json:"fingerprint"`
}

// validateBuildFingerprint ensures a build identity is one portable path
// component before it is used below .xiron/builds or persisted as current.
// The production fingerprint is a SHA-256 hex digest; tests and migrations may
// use other simple identifiers, so this validates path safety rather than hash
// length or encoding.
func validateBuildFingerprint(fingerprint string) error {
	if strings.TrimSpace(fingerprint) == "" || fingerprint != strings.TrimSpace(fingerprint) {
		return fmt.Errorf("build fingerprint is required")
	}
	for _, r := range fingerprint {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-') {
			return fmt.Errorf("build fingerprint %q contains characters that are not portable in a path", fingerprint)
		}
	}
	if fingerprint == "." || fingerprint == ".." {
		return fmt.Errorf("build fingerprint %q is not a valid path component", fingerprint)
	}
	return nil
}

// BuildDir returns the immutable build directory for a given fingerprint.
func BuildDir(projectRoot, fingerprint string) string {
	return filepath.Join(projectRoot, xironDirectory, buildsDirectory, fingerprint)
}

// BuildRecordPath returns the path of the immutable build record for a fingerprint.
func BuildRecordPath(projectRoot, fingerprint string) string {
	return filepath.Join(BuildDir(projectRoot, fingerprint), buildRecordFile)
}

// CurrentPointerPath returns the path of the mutable current build pointer.
func CurrentPointerPath(projectRoot string) string {
	return filepath.Join(projectRoot, xironDirectory, currentPointerFile)
}

// SaveBuildRecord persists an immutable build record for projectRoot at the
// given fingerprint. The record is written to .xiron/builds/<fingerprint>/build.json.
// The current pointer is NOT updated; call UpdateCurrentPointer separately.
func SaveBuildRecord(projectRoot, fingerprint string, record BuildRecord) error {
	unlock, err := lockBuildRecords(projectRoot)
	if err != nil {
		return fmt.Errorf("lock project builds: %w", err)
	}
	defer unlock()
	return saveBuildRecordLocked(projectRoot, fingerprint, record)
}

// SaveBuildRecordAndSetCurrent publishes a complete immutable build and makes
// it current while holding one project lock. This prevents pruning or another
// build from observing the gap between record publication and pointer update.
func SaveBuildRecordAndSetCurrent(projectRoot, fingerprint string, record BuildRecord) error {
	unlock, err := lockBuildRecords(projectRoot)
	if err != nil {
		return fmt.Errorf("lock project builds: %w", err)
	}
	defer unlock()
	if err := saveBuildRecordLocked(projectRoot, fingerprint, record); err != nil {
		return err
	}
	if err := saveCurrentPointerLocked(projectRoot, fingerprint); err != nil {
		return fmt.Errorf("save current pointer: %w", err)
	}
	return nil
}

func saveBuildRecordLocked(projectRoot, fingerprint string, record BuildRecord) (resultErr error) {
	if err := validateBuildFingerprint(fingerprint); err != nil {
		return err
	}
	if record.Fingerprint != fingerprint {
		return fmt.Errorf("build record fingerprint %q does not match destination %q", record.Fingerprint, fingerprint)
	}
	root, err := filepath.Abs(projectRoot)
	if err != nil {
		return err
	}
	catalog, err := artifact.NewReferenceCatalog(filepath.Join(root, xironDirectory, "objects", "references"))
	if err != nil {
		return err
	}
	before, err := catalog.List(context.Background())
	if err != nil {
		return fmt.Errorf("snapshot artifact references before build publication: %w", err)
	}
	type referenceKey struct {
		kind, owner, digest string
	}
	beforeSet := make(map[referenceKey]struct{}, len(before))
	for _, ref := range before {
		beforeSet[referenceKey{kind: string(ref.Kind), owner: ref.Owner, digest: ref.Digest}] = struct{}{}
	}
	published := false
	defer func() {
		if published {
			return
		}
		// A failed build-record write must not leave newly-created roots behind.
		// Existing roots are never rolled back, even when this build is retried.
		after, listErr := catalog.List(context.Background())
		if listErr != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("reconcile artifact references after failed build publication: %w", listErr))
			return
		}
		for _, ref := range after {
			key := referenceKey{kind: string(ref.Kind), owner: ref.Owner, digest: ref.Digest}
			if _, existed := beforeSet[key]; existed || ref.Kind != artifact.ReferenceBuildArtifact {
				continue
			}
			if removeErr := catalog.Remove(context.Background(), ref.Kind, ref.Owner, ref.Digest); removeErr != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("roll back artifact reference %q: %w", ref.Owner, removeErr))
			}
		}
	}()
	if err := retainBuildArtifacts(projectRoot, fingerprint, &record); err != nil {
		return fmt.Errorf("retain build artifacts: %w", err)
	}
	dir := BuildDir(projectRoot, fingerprint)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create build directory: %w", err)
	}
	path := filepath.Join(dir, buildRecordFile)
	data, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return fmt.Errorf("encode build record: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".build-*.tmp")
	if err != nil {
		return fmt.Errorf("create build record staging file: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("set build record permissions: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write build record staging file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync build record staging file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close build record staging file: %w", err)
	}
	if err := replaceFile(tmpName, path); err != nil {
		return fmt.Errorf("publish build record: %w", err)
	}
	published = true
	return nil
}

// lockBuildRecords serializes build publication, current-pointer changes, and
// pruning across independent Xiron processes. Keep the lock file persistent:
// unlinking it after release can split waiters across different inodes.
func lockBuildRecords(projectRoot string) (func(), error) {
	if strings.TrimSpace(projectRoot) == "" {
		return nil, fmt.Errorf("project root is required")
	}
	root, err := filepath.Abs(projectRoot)
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(root, xironDirectory)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := runtimepin.Acquire(context.Background(), filepath.Join(dir, "builds.lock"), runtimepin.Exclusive)
	if err != nil {
		return nil, err
	}
	return func() { _ = lock.Close() }, nil
}

// resolveBuildManifestPath rejects symlinked path components and non-regular
// targets before copying a manifest into the CAS. Lexical containment alone
// cannot prevent a project-local symlink from exposing a host file.
func resolveBuildManifestPath(root, manifestPath string) (string, error) {
	if strings.TrimSpace(manifestPath) == "" {
		return "", fmt.Errorf("manifest path is required")
	}
	rel := filepath.Clean(filepath.FromSlash(manifestPath))
	if filepath.IsAbs(rel) || filepath.VolumeName(rel) != "" || rel == "." || rel == ".." ||
		strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("manifest path must be project-relative")
	}
	current := root
	parts := strings.Split(rel, string(filepath.Separator))
	for index, part := range parts {
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("manifest path contains symlink component %q", part)
		}
		if index < len(parts)-1 && !info.IsDir() {
			return "", fmt.Errorf("manifest path component %q is not a directory", part)
		}
		if index == len(parts)-1 && !info.Mode().IsRegular() {
			return "", fmt.Errorf("manifest target is not a regular file")
		}
	}
	return current, nil
}

// retainBuildArtifacts copies every Assembly manifest into the project CAS and
// registers a durable root owned by the immutable build record. Old build roots
// intentionally remain until a future explicit build-pruning operation removes
// the corresponding record and references together.
func retainBuildArtifacts(projectRoot, fingerprint string, record *BuildRecord) error {
	if record == nil {
		return fmt.Errorf("build record is nil")
	}
	root, err := filepath.Abs(projectRoot)
	if err != nil {
		return err
	}
	cas, err := artifact.NewFileCAS(filepath.Join(root, xironDirectory, "objects", "builds"))
	if err != nil {
		return err
	}
	catalog, err := artifact.NewReferenceCatalog(filepath.Join(root, xironDirectory, "objects", "references"))
	if err != nil {
		return err
	}
	for index := range record.Assemblies {
		assembly := &record.Assemblies[index]
		// Older records without a manifest path remain readable, but cannot
		// root a build artifact in the CAS.
		if strings.TrimSpace(assembly.ManifestPath) == "" {
			continue
		}
		manifestPath, err := resolveBuildManifestPath(root, assembly.ManifestPath)
		if err != nil {
			return fmt.Errorf("resolve manifest for assembly %q: %w", assembly.Name, err)
		}
		digest, err := artifact.DigestFile(manifestPath)
		if err != nil {
			return fmt.Errorf("digest manifest for assembly %q: %w", assembly.Name, err)
		}
		if _, _, err := cas.EnsureFile(context.Background(), manifestPath, digest); err != nil {
			return fmt.Errorf("retain manifest for assembly %q: %w", assembly.Name, err)
		}
		owner := filepath.ToSlash(filepath.Join("project", root, "build", fingerprint, assembly.Name))
		if err := catalog.Register(context.Background(), artifact.ReferenceBuildArtifact, owner, digest); err != nil {
			return fmt.Errorf("register manifest for assembly %q: %w", assembly.Name, err)
		}
		assembly.ArtifactDigest = digest
	}
	return nil
}

// PruneBuildRecords removes obsolete immutable build records while preserving
// the newest keep records and the build currently selected by current.json.
// Artifact references are removed only after the corresponding build directory
// has been deleted; a catalog cleanup failure therefore leaves conservative
// stale roots rather than making a still-present build collectible.
//
// The operation fails closed if any build directory or record is malformed.
// It never deletes CAS objects. A caller should serialize pruning with builds
// for the same project.
func PruneBuildRecords(projectRoot string, keep int) ([]string, error) {
	if keep < 1 {
		return nil, fmt.Errorf("build retention count must be at least 1")
	}
	root, err := filepath.Abs(projectRoot)
	if err != nil {
		return nil, err
	}
	unlock, err := lockBuildRecords(root)
	if err != nil {
		return nil, fmt.Errorf("lock project builds: %w", err)
	}
	defer unlock()
	buildsRoot := filepath.Join(root, xironDirectory, buildsDirectory)
	entries, err := os.ReadDir(buildsRoot)
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("read build directory: %w", err)
	}
	if os.IsNotExist(err) {
		entries = nil
	}
	current, err := LoadCurrentPointer(root)
	if err != nil && err != ErrNotBuilt {
		return nil, fmt.Errorf("read current build before pruning: %w", err)
	}
	type retainedBuild struct {
		fingerprint string
		builtAt     time.Time
		path        string
	}
	builds := make([]retainedBuild, 0, len(entries))
	for _, entry := range entries {
		path := filepath.Join(buildsRoot, entry.Name())
		info, err := os.Lstat(path)
		if err != nil {
			return nil, fmt.Errorf("inspect build %q: %w", entry.Name(), err)
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("build entry %q is not a regular directory", entry.Name())
		}
		var record BuildRecord
		if err := LoadBuildRecord(root, entry.Name(), &record); err != nil {
			return nil, fmt.Errorf("validate build %q before pruning: %w", entry.Name(), err)
		}
		if record.Fingerprint != entry.Name() {
			return nil, fmt.Errorf("build directory %q contains record for %q", entry.Name(), record.Fingerprint)
		}
		builds = append(builds, retainedBuild{fingerprint: entry.Name(), builtAt: record.BuiltAt, path: path})
	}
	if current != "" {
		found := false
		for _, build := range builds {
			if build.fingerprint == current {
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("current build %q is missing; refusing to prune", current)
		}
	}
	sort.Slice(builds, func(i, j int) bool {
		if builds[i].builtAt.Equal(builds[j].builtAt) {
			return builds[i].fingerprint > builds[j].fingerprint
		}
		return builds[i].builtAt.After(builds[j].builtAt)
	})
	protected := make(map[string]bool, keep+1)
	for i := 0; i < len(builds) && i < keep; i++ {
		protected[builds[i].fingerprint] = true
	}
	if current != "" {
		protected[current] = true
	}
	catalog, err := artifact.NewReferenceCatalog(filepath.Join(root, xironDirectory, "objects", "references"))
	if err != nil {
		return nil, err
	}
	references, err := catalog.List(context.Background())
	if err != nil {
		return nil, fmt.Errorf("list artifact references before pruning: %w", err)
	}
	// A process can stop after deleting a build directory but before removing
	// its CAS roots. Such roots are no longer discoverable by iterating build
	// directories, so reconcile them from the catalog on every prune pass.
	// The catalog is project-local and owner names are scoped to this absolute
	// project root; references for other projects or owner kinds are untouched.
	ownerPrefix := filepath.ToSlash(filepath.Join("project", root, "build")) + "/"
	existingBuilds := make(map[string]bool, len(builds))
	for _, build := range builds {
		existingBuilds[build.fingerprint] = true
	}
	for _, ref := range references {
		if ref.Kind != artifact.ReferenceBuildArtifact || !strings.HasPrefix(ref.Owner, ownerPrefix) {
			continue
		}
		remainder := strings.TrimPrefix(ref.Owner, ownerPrefix)
		fingerprint, assembly, found := strings.Cut(remainder, "/")
		if !found || assembly == "" {
			return nil, fmt.Errorf("invalid project build artifact owner %q; refusing to prune", ref.Owner)
		}
		if err := validateBuildFingerprint(fingerprint); err != nil {
			return nil, fmt.Errorf("invalid project build artifact owner %q: %w", ref.Owner, err)
		}
		if existingBuilds[fingerprint] {
			continue
		}
		if err := catalog.Remove(context.Background(), ref.Kind, ref.Owner, ref.Digest); err != nil {
			return nil, fmt.Errorf("remove orphaned artifact reference for build %q: %w", fingerprint, err)
		}
	}
	removed := make([]string, 0)
	for _, build := range builds {
		if protected[build.fingerprint] {
			continue
		}
		if err := os.RemoveAll(build.path); err != nil {
			return removed, fmt.Errorf("remove build %q: %w", build.fingerprint, err)
		}
		buildOwnerPrefix := ownerPrefix + build.fingerprint + "/"
		for _, ref := range references {
			if ref.Kind != artifact.ReferenceBuildArtifact || !strings.HasPrefix(ref.Owner, buildOwnerPrefix) {
				continue
			}
			if err := catalog.Remove(context.Background(), ref.Kind, ref.Owner, ref.Digest); err != nil {
				return removed, fmt.Errorf("remove artifact reference for build %q: %w", build.fingerprint, err)
			}
		}
		removed = append(removed, build.fingerprint)
	}
	sort.Strings(removed)
	return removed, nil
}

// LoadBuildRecord reads the immutable build record for a fingerprint.
func LoadBuildRecord(projectRoot, fingerprint string, out *BuildRecord) error {
	if out == nil {
		return fmt.Errorf("build record destination is nil")
	}
	if err := validateBuildFingerprint(fingerprint); err != nil {
		return err
	}
	path := BuildRecordPath(projectRoot, fingerprint)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return ErrNotBuilt
		}
		return fmt.Errorf("read build record: %w", err)
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("decode build record: %w", err)
	}
	if out.Fingerprint != fingerprint {
		return fmt.Errorf("build record fingerprint %q does not match directory %q", out.Fingerprint, fingerprint)
	}
	out.migrateLegacy()
	return nil
}

// migrateLegacy upgrades a pre-multi-Assembly build record in place. Such a
// record stored a single assembly key and frozen executor set and no
// `assemblies` list; it is presented as one AssemblyBuild named by the recorded
// key, so consumers do not need a second code path for old records. The legacy
// fields are cleared so a subsequent save writes only the current shape.
func (r *BuildRecord) migrateLegacy() {
	if len(r.Assemblies) > 0 || r.LegacyKey == nil {
		return
	}
	name := r.LegacyKey.AssemblyID
	r.Assemblies = []AssemblyBuild{{
		Name:         name,
		ManifestPath: filepath.ToSlash(filepath.Join(xironDirectory, assembliesDirectory, name, manifestFile)),
		Key:          *r.LegacyKey,
		Executors:    r.LegacyExecutors,
	}}
	r.LegacyKey = nil
	r.LegacyExecutors = nil
}

// SaveCurrentPointer atomically updates the current build pointer.
// Uses write-rename for atomicity.
func SaveCurrentPointer(projectRoot, fingerprint string) error {
	unlock, err := lockBuildRecords(projectRoot)
	if err != nil {
		return fmt.Errorf("lock project builds: %w", err)
	}
	defer unlock()
	return saveCurrentPointerLocked(projectRoot, fingerprint)
}

func saveCurrentPointerLocked(projectRoot, fingerprint string) error {
	if err := validateBuildFingerprint(fingerprint); err != nil {
		return err
	}
	path := CurrentPointerPath(projectRoot)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create current pointer directory: %w", err)
	}
	data, err := json.MarshalIndent(CurrentPointer{Fingerprint: fingerprint}, "", "  ")
	if err != nil {
		return fmt.Errorf("encode current pointer: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".current-*.tmp")
	if err != nil {
		return fmt.Errorf("create current pointer staging file: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("set current pointer permissions: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write current pointer staging file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync current pointer staging file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close current pointer staging file: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("publish current pointer: %w", err)
	}
	return nil
}

// LoadCurrentPointer reads the current build fingerprint pointer.
func LoadCurrentPointer(projectRoot string) (string, error) {
	path := CurrentPointerPath(projectRoot)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return "", ErrNotBuilt
		}
		return "", fmt.Errorf("read current pointer: %w", err)
	}
	var ptr CurrentPointer
	if err := json.Unmarshal(data, &ptr); err != nil {
		return "", fmt.Errorf("decode current pointer: %w", err)
	}
	if err := validateBuildFingerprint(ptr.Fingerprint); err != nil {
		return "", fmt.Errorf("decode current pointer: %w", err)
	}
	return ptr.Fingerprint, nil
}

// FingerprintInputs enumerates the authoring inputs a fingerprint covers. Every
// field is optional: only declared paths participate in the hash.
type FingerprintInputs struct {
	// ConfigFile is the absolute path of the effective project config file.
	ConfigFile string

	// Entry is the Assembly entry source file (assembly.ts, assembly.yaml, ...).
	Entry string

	// Sources are additional authoring inputs: capability/ directory, local
	// executor roots, any file whose change invalidates the built Assembly.
	Sources []string

	// Exclude are absolute paths whose content does NOT participate in the
	// hash (for example local executor build artifacts whose exact bytes are
	// derived by build commands and would otherwise churn the fingerprint).
	// A path that names a directory excludes that entire subtree. Files under
	// an excluded directory never resolve it into a fingerprint input.
	Exclude []string
}

// ComputeFingerprint hashes the authoring inputs listed in in. Files inside
// scanned directories are sorted so the fingerprint is stable; generated or
// environment-owned directories (.xiron, node_modules, .git) are skipped.
// A declared input that does not exist is an error: the fingerprint must
// reflect exactly what the build consumed.
func ComputeFingerprint(in FingerprintInputs) (string, error) {
	excluded := make(map[string]bool, len(in.Exclude))
	for _, p := range in.Exclude {
		if strings.TrimSpace(p) == "" {
			continue
		}
		excluded[filepath.Clean(p)] = true
	}

	paths := []string{in.ConfigFile, in.Entry}
	paths = append(paths, in.Sources...)

	var files []string
	for _, p := range paths {
		if strings.TrimSpace(p) == "" {
			continue
		}
		info, err := os.Stat(p)
		if err != nil {
			return "", fmt.Errorf("fingerprint input %s: %w", p, err)
		}
		if isExcluded(filepath.Clean(p), excluded) {
			continue
		}
		if !info.IsDir() {
			files = append(files, filepath.Clean(p))
			continue
		}
		collected, err := collectFingerprintFiles(p, excluded)
		if err != nil {
			return "", err
		}
		files = append(files, collected...)
	}

	sort.Strings(files)

	h := sha256.New()
	for _, f := range files {
		writeFingerprintFile(h, f)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// collectFingerprintFiles walks dir and returns its authoring files, skipping
// generated or environment-owned subdirectories and any excluded paths.
func collectFingerprintFiles(dir string, excluded map[string]bool) ([]string, error) {
	var out []string
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if isExcluded(path, excluded) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", ".xiron", "node_modules", "dist", "build", ".publish":
				return filepath.SkipDir
			}
			return nil
		}
		out = append(out, filepath.Clean(path))
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan fingerprint directory %s: %w", dir, err)
	}
	return out, nil
}

// isExcluded reports whether path or one of its parents is in excluded.
func isExcluded(path string, excluded map[string]bool) bool {
	for p := path; ; p = filepath.Dir(p) {
		if excluded[p] {
			return true
		}
		parent := filepath.Dir(p)
		if parent == p {
			return false
		}
	}
}

// writeFingerprintFile records one file's name and content into h.
func writeFingerprintFile(h hash.Hash, path string) {
	data, err := os.ReadFile(path)
	if err != nil {
		// A file can vanish between scanning and hashing; record a readable
		// tombstone so the hash still depends on the name and the error stays
		// visible in the mismatch rather than silently skipping the file.
		fmt.Fprintf(h, "%s\000<unreadable:%v>\n", filepath.ToSlash(path), err)
		return
	}
	fmt.Fprintf(h, "%s\000%d\000", filepath.ToSlash(path), len(data))
	h.Write(data)
	fmt.Fprint(h, "\n")
}
