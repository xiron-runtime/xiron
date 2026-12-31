package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/xiron-runtime/xiron/application/executor"
	"github.com/xiron-runtime/xiron/application/internal/artifact"
	"github.com/xiron-runtime/xiron/shared/runtimepin"
	executorrt "github.com/xiron-runtime/xiron/shared/types/executor"
)

// FileassemblyStore is a Store rooted at a local directory, by default
// ~/.xiron/executors.
type FileassemblyStore struct {
	root string
}

// NewFileassemblyStore validates and returns a fileassembly store rooted at root.
func NewFileassemblyStore(root string) (*FileassemblyStore, error) {
	if strings.TrimSpace(root) == "" {
		return nil, fmt.Errorf("executor store root is required")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("resolve executor store root: %w", err)
	}
	return &FileassemblyStore{root: filepath.Clean(abs)}, nil
}

func (s *FileassemblyStore) Root() string {
	return s.root
}

// VerifyInstalled re-hashes a generation under a shared pin before it is reused.
func (s *FileassemblyStore) VerifyInstalled(ctx context.Context, installed *executor.Installed) error {
	if installed == nil {
		return fmt.Errorf("%w: installed executor is nil", executor.ErrNotFound)
	}
	expected, err := s.installedDir(installed.Type, installed.Version, installed.Digest)
	if err != nil {
		return err
	}
	if filepath.Clean(installed.RootDir) != filepath.Clean(expected) {
		return fmt.Errorf("%w: installed executor path does not match its content identity", executor.ErrManifestInvalid)
	}
	pin, err := s.AcquireGenerationPin(ctx, installed.Type, installed.Version, installed.Digest, runtimepin.Shared)
	if err != nil {
		return fmt.Errorf("pin installed executor %s@%s: %w", installed.Type, installed.Version, err)
	}
	defer pin.Close()
	info, err := os.Lstat(expected)
	if err != nil {
		return fmt.Errorf("inspect installed executor %s@%s: %w", installed.Type, installed.Version, err)
	}
	if isPathSymlinkOrReparse(expected, info) || !info.IsDir() {
		return fmt.Errorf("%w: installed executor root is not a regular directory", executor.ErrManifestInvalid)
	}
	recordPath := filepath.Join(expected, executorrt.InstallFile)
	recordInfo, err := os.Lstat(recordPath)
	if err != nil || isPathSymlinkOrReparse(recordPath, recordInfo) || !recordInfo.Mode().IsRegular() {
		return fmt.Errorf("%w: installed executor record is not a regular file", executor.ErrManifestInvalid)
	}
	record, err := executor.ReadInstallRecord(recordPath)
	if err != nil {
		return fmt.Errorf("read installed executor record: %w", err)
	}
	if record.Type != installed.Type || record.Version != installed.Version || record.Digest != installed.Digest {
		return fmt.Errorf("%w: installed executor record identity mismatch", executor.ErrManifestInvalid)
	}
	actual, err := artifact.DigestTreeExcluding(expected, executorrt.InstallFile)
	if err != nil {
		return fmt.Errorf("hash installed executor %s@%s: %w", installed.Type, installed.Version, err)
	}
	if actual != installed.Digest {
		return fmt.Errorf("%w: installed executor %s@%s has digest %s but content hashes to %s", executor.ErrIntegrityConflict, installed.Type, installed.Version, installed.Digest, actual)
	}
	return nil
}

func (s *FileassemblyStore) InstalledDir(typ, version, digest string) (string, error) {
	return s.installedDir(typ, version, digest)
}

// GenerationPinPath returns the stable coordination file for an exact
// (type, version, digest). The file is outside version directories so
// reclamation cannot unlink a lock while another process is waiting on it.
// Callers must use runtimepin.Acquire and must never remove the returned file.
func (s *FileassemblyStore) GenerationPinPath(typ, version, digest string) (string, error) {
	if _, err := s.installedDir(typ, version, digest); err != nil {
		return "", err
	}
	return runtimepin.LockPath(s.root, typ, version, digest)
}

// AcquireGenerationPin creates the store-level pin directory safely and
// acquires a shared or exclusive cross-process pin for an exact generation.
// The persistent lock file is never removed by this method or by Lock.Close.
func (s *FileassemblyStore) AcquireGenerationPin(ctx context.Context, typ, version, digest string, mode runtimepin.Mode) (*runtimepin.Lock, error) {
	path, err := s.GenerationPinPath(typ, version, digest)
	if err != nil {
		return nil, err
	}
	pinDir := filepath.Dir(path)
	if err := s.ensureSafeDirectoryPath(pinDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(pinDir, 0o700); err != nil {
		return nil, fmt.Errorf("create executor pin directory: %w", err)
	}
	if err := s.ensureSafeDirectoryPath(pinDir); err != nil {
		return nil, err
	}
	return runtimepin.Acquire(ctx, path, mode)
}

func (s *FileassemblyStore) Stage() (string, error) {
	if err := s.ensureSafeDirectoryPath(s.root); err != nil {
		return "", err
	}
	if err := os.MkdirAll(s.root, 0o755); err != nil {
		return "", fmt.Errorf("create executor store root: %w", err)
	}
	return os.MkdirTemp(s.root, ".tmp-*")
}

// Commit installs a new version only when no different digest is active.
// The immutable candidate directory is committed first, then active.json is
// atomically switched to the new digest.
func (s *FileassemblyStore) Commit(ctx context.Context, stage, typ, version, digest string) (*executor.Installed, error) {
	return s.commit(ctx, stage, typ, version, digest, false)
}

// Replace activates a new immutable digest after the candidate has been fully
// staged and validated. The previous digest remains on disk for existing readers.
func (s *FileassemblyStore) Replace(ctx context.Context, stage, typ, version, digest string) (*executor.Installed, error) {
	return s.commit(ctx, stage, typ, version, digest, true)
}

func (s *FileassemblyStore) commit(ctx context.Context, stage, typ, version, digest string, replace bool) (*executor.Installed, error) {
	if !validActiveDigest(digest) {
		return nil, fmt.Errorf("%w: invalid executor digest %q", executor.ErrManifestInvalid, digest)
	}
	stage, err := s.validateStageDirectory(stage)
	if err != nil {
		return nil, err
	}
	final, err := s.installedDir(typ, version, digest)
	if err != nil {
		return nil, err
	}
	if err := s.ensureSafeDirectoryPath(filepath.Dir(final)); err != nil {
		return nil, err
	}
	var installed *executor.Installed
	err = s.withVersionLock(ctx, typ, version, func() error {
		if err := s.ensureSafeDirectoryPath(filepath.Dir(final)); err != nil {
			return err
		}
		current, currentErr := s.getActiveLocked(ctx, typ, version)
		switch {
		case currentErr == nil:
			if current.Digest == digest {
				currentRecord, err := executor.ReadInstallRecord(filepath.Join(current.RootDir, executorrt.InstallFile))
				if err != nil {
					return err
				}
				if err := s.registerArchiveReference(currentRecord); err != nil {
					return fmt.Errorf("register installed executor archive root: %w", err)
				}
				installed = current
				return executor.ErrAlreadyInstalled
			}
			if !replace {
				return fmt.Errorf("%w: %s@%s already installed with digest %s, refusing to replace with %s", executor.ErrIntegrityConflict, typ, version, current.Digest, digest)
			}
		case errors.Is(currentErr, executor.ErrNotFound):
		default:
			return currentErr
		}

		// Validate the staged record before moving anything into the immutable
		// content-addressed namespace. A malformed stage must never become a
		// committed orphan or an activation candidate.
		if err := s.ensureSafeDirectoryPath(stage); err != nil {
			return err
		}
		stageInfo, err := os.Lstat(stage)
		if err != nil || isPathSymlinkOrReparse(stage, stageInfo) || !stageInfo.IsDir() {
			return fmt.Errorf("%w: executor stage is not a regular directory", executor.ErrManifestInvalid)
		}
		stageRecordPath := filepath.Join(stage, executorrt.InstallFile)
		stageRecordInfo, err := os.Lstat(stageRecordPath)
		if err != nil || isPathSymlinkOrReparse(stageRecordPath, stageRecordInfo) || !stageRecordInfo.Mode().IsRegular() {
			return fmt.Errorf("%w: staged executor record is not a regular file", executor.ErrManifestInvalid)
		}
		record, err := executor.ReadInstallRecord(stageRecordPath)
		if err != nil {
			return fmt.Errorf("read staged executor record: %w", err)
		}
		candidate := record.Installed()
		if candidate.Type != typ || candidate.Version != version || candidate.Digest != digest {
			return fmt.Errorf("%w: staged install identity does not match %s@%s@%s", executor.ErrManifestInvalid, typ, version, digest)
		}

		versionDir := filepath.Dir(final)
		if err := os.MkdirAll(versionDir, 0o755); err != nil {
			return fmt.Errorf("create executor version directory: %w", err)
		}
		finalInfo, statErr := os.Lstat(final)
		if errors.Is(statErr, os.ErrNotExist) {
			if err := os.Rename(stage, final); err != nil {
				return fmt.Errorf("commit executor %s@%s@%s: %w", typ, version, digest, err)
			}
		} else if statErr != nil {
			return statErr
		} else {
			if isPathSymlinkOrReparse(final, finalInfo) || !finalInfo.IsDir() {
				return fmt.Errorf("%w: existing digest path is not a regular directory", executor.ErrManifestInvalid)
			}
			// A previous interrupted attempt may already have published this
			// digest directory. Reuse it only when its record proves the exact
			// requested identity.
			recordPath := filepath.Join(final, executorrt.InstallFile)
			recordInfo, err := os.Lstat(recordPath)
			if err != nil || isPathSymlinkOrReparse(recordPath, recordInfo) || !recordInfo.Mode().IsRegular() {
				_ = os.RemoveAll(final)
				return fmt.Errorf("%w: existing digest directory has an unsafe install record", executor.ErrManifestInvalid)
			}
			existing, err := executor.ReadInstallRecord(recordPath)
			if err != nil {
				_ = os.RemoveAll(final)
				return fmt.Errorf("read existing committed executor record: %w", err)
			}
			if existing.Type != typ || existing.Version != version || existing.Digest != digest {
				_ = os.RemoveAll(final)
				return fmt.Errorf("%w: existing digest directory does not match %s@%s@%s", executor.ErrManifestInvalid, typ, version, digest)
			}
			candidate = existing.Installed()
		}

		committedRecord, err := executor.ReadInstallRecord(filepath.Join(final, executorrt.InstallFile))
		if err != nil {
			return fmt.Errorf("read committed executor install record: %w", err)
		}
		if err := s.registerArchiveReference(committedRecord); err != nil {
			return fmt.Errorf("register executor archive root before activation: %w", err)
		}
		if err := writeActiveInstall(versionDir, digest); err != nil {
			if errors.Is(currentErr, executor.ErrNotFound) {
				_ = os.RemoveAll(final)
			}
			return err
		}
		candidate.RootDir = final
		candidate.ManifestPath = filepath.Join(final, executorrt.ManifestFile)
		candidate.ArtifactPath = final
		installed = candidate
		return nil
	})
	return installed, err
}

// withVersionLock serializes activation and removal across processes. Lock files
// live outside version directories so removal never unlinks a held lock.
func (s *FileassemblyStore) withVersionLock(ctx context.Context, typ, version string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureSafeDirectoryPath(s.root); err != nil {
		return err
	}
	lockDir := filepath.Join(s.root, ".locks")
	if err := s.ensureSafeDirectoryPath(lockDir); err != nil {
		return err
	}
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		return fmt.Errorf("create executor lock directory: %w", err)
	}
	key := sha256.Sum256([]byte(typ + "\x00" + version))
	lockPath := filepath.Join(lockDir, hex.EncodeToString(key[:])+".lock")
	if lockInfo, err := os.Lstat(lockPath); err == nil && isPathSymlinkOrReparse(lockPath, lockInfo) {
		return fmt.Errorf("%w: executor lock path is a reparse point", executor.ErrManifestInvalid)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	file, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open executor version lock: %w", err)
	}
	defer file.Close()
	unlock, err := acquireVersionFileLock(ctx, file)
	if err != nil {
		return fmt.Errorf("acquire executor version lock: %w", err)
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn()
}

// Get returns the active installed executor for an exact version.
// A present active pointer is authoritative and is never bypassed by scanning
// another digest directory. Reads share the per-version OS lock with activation
// so Windows can replace active.json without racing open reader handles.
func (s *FileassemblyStore) Get(ctx context.Context, typ, version string) (*executor.Installed, error) {
	versionDir, err := s.versionDir(typ, version)
	if err != nil {
		return nil, err
	}
	if err := s.ensureSafeDirectoryPath(versionDir); err != nil {
		return nil, err
	}
	var installed *executor.Installed
	err = s.withVersionLock(ctx, typ, version, func() error {
		var err error
		installed, err = s.getActiveLocked(ctx, typ, version)
		return err
	})
	return installed, err
}

// getActiveLocked resolves an active pointer or upgrades a single legacy
// install. The caller must hold the version lock.
func (s *FileassemblyStore) getActiveLocked(ctx context.Context, typ, version string) (*executor.Installed, error) {
	versionDir, err := s.versionDir(typ, version)
	if err != nil {
		return nil, err
	}
	if err := s.ensureSafeDirectoryPath(versionDir); err != nil {
		return nil, err
	}
	if installed, found, err := readActiveInstall(versionDir, typ, version); err != nil {
		return nil, err
	} else if found {
		return installed, nil
	}
	_, migrateErr := migrateFlatInstall(versionDir)
	entries, err := os.ReadDir(versionDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s@%s", executor.ErrNotFound, typ, version)
	}
	if err != nil {
		return nil, err
	}
	var candidates []*executor.Installed
	seenDigests := make(map[string]struct{})
	for _, entry := range entries {
		digestDir := filepath.Join(versionDir, entry.Name())
		entryInfo, err := entry.Info()
		if err != nil {
			return nil, err
		}
		if isPathSymlinkOrReparse(digestDir, entryInfo) {
			return nil, fmt.Errorf("%w: digest entry %q is a symlink or reparse point", executor.ErrManifestInvalid, entry.Name())
		}
		if !entryInfo.IsDir() {
			continue
		}
		digest, ok := digestFromDirectoryName(entry.Name())
		if !ok {
			return nil, fmt.Errorf("%w: digest directory %q has an invalid portable name", executor.ErrManifestInvalid, entry.Name())
		}
		if _, exists := seenDigests[digest]; exists {
			return nil, fmt.Errorf("%w: digest %q has multiple on-disk directory encodings", executor.ErrManifestInvalid, digest)
		}
		seenDigests[digest] = struct{}{}
		recordPath := filepath.Join(digestDir, executorrt.InstallFile)
		recordInfo, err := os.Lstat(recordPath)
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: digest directory %q has no install record", executor.ErrManifestInvalid, entry.Name())
		}
		if err != nil || isPathSymlinkOrReparse(recordPath, recordInfo) || !recordInfo.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: digest directory %q has an unsafe install record", executor.ErrManifestInvalid, entry.Name())
		}
		record, err := executor.ReadInstallRecord(recordPath)
		if err != nil {
			return nil, fmt.Errorf("%w: digest directory %q has an unreadable install record: %v", executor.ErrManifestInvalid, entry.Name(), err)
		}
		candidate := record.Installed()
		if candidate.Type != typ || candidate.Version != version || candidate.Digest != digest {
			return nil, fmt.Errorf("%w: digest directory %q has mismatched install identity", executor.ErrManifestInvalid, entry.Name())
		}
		candidate.RootDir = digestDir
		candidate.ManifestPath = filepath.Join(digestDir, executorrt.ManifestFile)
		candidate.ArtifactPath = digestDir
		candidates = append(candidates, candidate)
	}
	switch len(candidates) {
	case 0:
		if migrateErr != nil {
			return nil, migrateErr
		}
		return nil, fmt.Errorf("%w: %s@%s", executor.ErrNotFound, typ, version)
	case 1:
		if err := writeActiveInstall(versionDir, candidates[0].Digest); err != nil {
			return nil, fmt.Errorf("activate migrated executor %s@%s: %w", typ, version, err)
		}
		return candidates[0], nil
	default:
		return nil, fmt.Errorf("%w: executor %s@%s has %d digests but no active pointer", executor.ErrManifestInvalid, typ, version, len(candidates))
	}
}

func (s *FileassemblyStore) List(ctx context.Context, typ string) ([]executor.Installed, error) {
	keys := make(map[string][2]string)
	if strings.TrimSpace(typ) == "" {
		// Include active pointers as well as install records so a dangling
		// pointer cannot disappear from inventory.
		_ = filepath.Walk(s.root, func(path string, info os.FileInfo, walkErr error) error {
			if walkErr != nil || info.IsDir() {
				return nil
			}
			switch info.Name() {
			case activeInstallFile:
				rel, err := filepath.Rel(s.root, filepath.Dir(path))
				if err == nil {
					parts := strings.Split(filepath.ToSlash(rel), "/")
					if len(parts) >= 2 {
						version := parts[len(parts)-1]
						name := strings.Join(parts[:len(parts)-1], ":")
						keys[name+"@"+version] = [2]string{name, version}
					}
				}
			case executorrt.InstallFile:
				record, err := executor.ReadInstallRecord(path)
				if err == nil {
					keys[record.Type+"@"+record.Version] = [2]string{record.Type, record.Version}
				}
			}
			return nil
		})
	} else {
		base, err := s.typeDir(typ)
		if err != nil {
			return nil, err
		}
		for _, versionDir := range s.listVersionDirs(base) {
			version := filepath.Base(versionDir)
			keys[typ+"@"+version] = [2]string{typ, version}
		}
	}
	out := make([]executor.Installed, 0, len(keys))
	for _, key := range keys {
		installed, err := s.Get(ctx, key[0], key[1])
		if errors.Is(err, executor.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("list executor %s@%s: %w", key[0], key[1], err)
		}
		out = append(out, *installed)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Version == out[j].Version {
			return out[i].Type < out[j].Type
		}
		return out[i].Version > out[j].Version
	})
	return out, nil
}

// walkInstallDirs returns every directory below root that directly contains an
// install.json record, flattening the <root>/<owner>/.../<version>/<digest> tree.
func (s *FileassemblyStore) walkInstallDirs(root string) []string {
	var out []string
	_ = filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if info.IsDir() || info.Name() != executorrt.InstallFile {
			return nil
		}
		out = append(out, filepath.Dir(path))
		return nil
	})
	return out
}

// registerArchiveReference roots the immutable archive before its executor
// generation is activated. A failed later activation can leave a conservative
// dangling root, but cannot expose an unrooted installed generation.
func (s *FileassemblyStore) registerArchiveReference(record *executor.InstallRecord) error {
	if record == nil || record.ArtifactDigest == "" {
		return nil
	}
	cache, err := artifact.NewFileCAS(filepath.Join(s.root, ".objects", "archives"))
	if err != nil {
		return err
	}
	if _, found, err := cache.Lookup(context.Background(), record.ArtifactDigest); err != nil {
		return err
	} else if !found {
		return fmt.Errorf("archive object %s is missing from the executor cache", record.ArtifactDigest)
	}
	catalog, err := artifact.NewReferenceCatalog(filepath.Join(s.root, ".objects", "references"))
	if err != nil {
		return err
	}
	owner := "executor/" + record.Type + "/" + record.Version + "/" + record.Digest
	return catalog.Register(context.Background(), artifact.ReferenceGlobalInstall, owner, record.ArtifactDigest)
}

// Remove deletes an installed version and all retained content-addressed
// generations. Replacement switches active.json and deliberately retains old
// generations for readers that already resolved them.
func (s *FileassemblyStore) Remove(ctx context.Context, typ, version string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	versionDir, err := s.versionDir(typ, version)
	if err != nil {
		return err
	}
	if err := s.ensureSafeDirectoryPath(versionDir); err != nil {
		return err
	}
	return s.withVersionLock(ctx, typ, version, func() error {
		if err := s.ensureSafeDirectoryPath(versionDir); err != nil {
			return err
		}
		if _, err := os.Stat(versionDir); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("%w: %s@%s", executor.ErrNotFound, typ, version)
			}
			return err
		}
		// Resolve/migrate under the version lock before enumerating generations.
		// Every generation must be exclusively pinned before RemoveAll so a
		// consumer holding a GenerationLease cannot lose its artifact directory.
		if _, err := s.getActiveLocked(ctx, typ, version); err != nil {
			return fmt.Errorf("resolve executor %s@%s before removal: %w", typ, version, err)
		}
		entries, err := os.ReadDir(versionDir)
		if err != nil {
			return fmt.Errorf("enumerate executor generations: %w", err)
		}
		pins := make([]*runtimepin.Lock, 0, len(entries))
		archiveReferences := make([]struct{ owner, digest string }, 0, len(entries))
		defer func() {
			for i := len(pins) - 1; i >= 0; i-- {
				_ = pins[i].Close()
			}
		}()
		for _, entry := range entries {
			if entry.Name() == activeInstallFile {
				continue
			}
			if !entry.IsDir() {
				return fmt.Errorf("%w: unexpected file %q in executor version directory", executor.ErrManifestInvalid, entry.Name())
			}
			digest, ok := digestFromDirectoryName(entry.Name())
			if !ok {
				return fmt.Errorf("%w: invalid generation directory %q", executor.ErrManifestInvalid, entry.Name())
			}
			pin, err := s.AcquireGenerationPin(ctx, typ, version, digest, runtimepin.Exclusive)
			if err != nil {
				return fmt.Errorf("generation %s is still in use or could not be pinned: %w", digest, err)
			}
			pins = append(pins, pin)
			recordPath := filepath.Join(versionDir, entry.Name(), executorrt.InstallFile)
			recordInfo, statErr := os.Lstat(recordPath)
			if statErr != nil || isPathSymlinkOrReparse(recordPath, recordInfo) || !recordInfo.Mode().IsRegular() {
				return fmt.Errorf("%w: generation %s has an unsafe install record", executor.ErrManifestInvalid, digest)
			}
			record, readErr := executor.ReadInstallRecord(recordPath)
			if readErr != nil {
				return fmt.Errorf("read generation %s install record: %w", digest, readErr)
			}
			if record.Type != typ || record.Version != version || record.Digest != digest {
				return fmt.Errorf("%w: generation %s install record identity mismatch", executor.ErrManifestInvalid, digest)
			}
			if record.ArtifactDigest != "" {
				archiveReferences = append(archiveReferences, struct{ owner, digest string }{"executor/" + typ + "/" + version + "/" + digest, record.ArtifactDigest})
			}
		}
		if err := os.RemoveAll(versionDir); err != nil {
			return fmt.Errorf("remove executor %s@%s: %w", typ, version, err)
		}
		if len(archiveReferences) > 0 {
			catalog, err := artifact.NewReferenceCatalog(filepath.Join(s.root, ".objects", "references"))
			if err != nil {
				return err
			}
			for _, ref := range archiveReferences {
				if err := catalog.Remove(ctx, artifact.ReferenceGlobalInstall, ref.owner, ref.digest); err != nil {
					return fmt.Errorf("release executor archive root %s: %w", ref.owner, err)
				}
			}
		}
		return nil
	})
}

// validateStageDirectory accepts only a real staging directory directly beneath
// the configured store root. Commit must never follow a caller-supplied symlink
// or rename content from outside the store into the immutable namespace.
func (s *FileassemblyStore) validateStageDirectory(stage string) (string, error) {
	abs, err := filepath.Abs(stage)
	if err != nil {
		return "", fmt.Errorf("resolve executor staging directory: %w", err)
	}
	abs = filepath.Clean(abs)
	if filepath.Dir(abs) != s.root {
		return "", fmt.Errorf("%w: staging directory must be a direct child of the executor store root", executor.ErrManifestInvalid)
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return "", fmt.Errorf("inspect executor staging directory: %w", err)
	}
	if isPathSymlinkOrReparse(abs, info) || !info.IsDir() {
		return "", fmt.Errorf("%w: executor staging path is not a regular directory", executor.ErrManifestInvalid)
	}
	recordPath := filepath.Join(abs, executorrt.InstallFile)
	recordInfo, err := os.Lstat(recordPath)
	if err != nil || isPathSymlinkOrReparse(recordPath, recordInfo) || !recordInfo.Mode().IsRegular() {
		return "", fmt.Errorf("%w: staging directory has no regular install record", executor.ErrManifestInvalid)
	}
	return abs, nil
}

// ensureSafeDirectoryPath rejects existing symlink or non-directory components
// between the store root and a version directory. It checks only existing
// components so callers can safely create a new version beneath a valid root.
func (s *FileassemblyStore) ensureSafeDirectoryPath(path string) error {
	rootInfo, err := os.Lstat(s.root)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("inspect executor store root: %w", err)
	}
	if isPathSymlinkOrReparse(s.root, rootInfo) || !rootInfo.IsDir() {
		return fmt.Errorf("%w: executor store root is not a regular directory", executor.ErrManifestInvalid)
	}
	rel, err := filepath.Rel(s.root, path)
	if err != nil {
		return fmt.Errorf("resolve executor store path: %w", err)
	}
	if rel == "." {
		return nil
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: executor path escapes store root", executor.ErrManifestInvalid)
	}
	current := s.root
	for _, part := range strings.Split(rel, string(filepath.Separator)) {
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("inspect executor directory %s: %w", current, err)
		}
		if isPathSymlinkOrReparse(current, info) || !info.IsDir() {
			return fmt.Errorf("%w: executor path component %s is not a regular directory", executor.ErrManifestInvalid, current)
		}
	}
	return nil
}

// installedDir returns the final content-addressed directory for an exact
// (type, version, digest).
func (s *FileassemblyStore) installedDir(typ, version, digest string) (string, error) {
	base, err := s.typeDir(typ)
	if err != nil {
		return "", err
	}
	versionPart, err := validateStoreSegment("version", version)
	if err != nil {
		return "", err
	}
	digestName, err := digestDirectoryName(strings.TrimSpace(digest))
	if err != nil {
		return "", err
	}
	return filepath.Join(base, versionPart, digestName), nil
}

// versionDir returns the store path for one exact version. The version is a
// single path segment, so every reader and mutator shares the same containment
// check before touching the filesystem.
func (s *FileassemblyStore) versionDir(typ, version string) (string, error) {
	base, err := s.typeDir(typ)
	if err != nil {
		return "", err
	}
	part, err := validateStoreSegment("version", version)
	if err != nil {
		return "", err
	}
	return filepath.Join(base, part), nil
}

// validateStoreSegment applies the shared executor path rule to a
// single store path component. It never rewrites the value: identity and the
// on-disk layout must use the same string.
func validateStoreSegment(kind, value string) (string, error) {
	part := strings.TrimSpace(value)
	if err := executorrt.ValidatePathSegment(part); err != nil {
		return "", fmt.Errorf("executor %s %q: %w", kind, value, err)
	}
	return part, nil
}

// typeDir maps a logical executor name to its store branch:
// "github:read" -> <root>/github/read.
func (s *FileassemblyStore) typeDir(typ string) (string, error) {
	path, err := executorrt.TypePath(typ)
	if err != nil {
		return "", err
	}
	return filepath.Join(s.root, path), nil
}

func (s *FileassemblyStore) listVersionDirs(base string) []string {
	entries, err := os.ReadDir(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return nil
	}
	var dirs []string
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dirs = append(dirs, filepath.Join(base, e.Name()))
	}
	return dirs
}
