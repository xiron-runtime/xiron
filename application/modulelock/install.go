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

	"github.com/xiron-runtime/xiron/application/internal/artifact"
	"github.com/xiron-runtime/xiron/shared/runtimepin"
)

const (
	installMaxEntries   = 10000
	installMaxBytes     = 2 << 30
	installMaxFileBytes = 512 << 20
)

// InstallOptions controls lockfile-first installation of one exact locked Module.
// ArchivePath must identify the package bytes selected by the lock's source adapter.
type InstallOptions struct {
	ArchivePath string
	CASRoot     string
	InstallRoot string
}

// InstallLocked verifies and installs exactly the selected lock entry. It never
// resolves versions or modifies the lockfile. Published packages are immutable;
// an existing destination is accepted only when its manifest digest matches.
func InstallLocked(ctx context.Context, lock Lock, moduleID string, options InstallOptions) (string, bool, error) {
	if ctx == nil {
		return "", false, errors.New("Module installation context is nil")
	}
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	if err := lock.Validate(); err != nil {
		return "", false, err
	}
	if err := ValidateID(moduleID); err != nil {
		return "", false, err
	}
	module, ok := lock.Modules[moduleID]
	if !ok {
		return "", false, fmt.Errorf("%w: Module %s is not locked", ErrInvalidLock, moduleID)
	}
	if strings.TrimSpace(options.ArchivePath) == "" || strings.TrimSpace(options.CASRoot) == "" || strings.TrimSpace(options.InstallRoot) == "" {
		return "", false, errors.New("archive path, CAS root, and install root are required")
	}
	cas, err := artifact.NewFileCAS(options.CASRoot)
	if err != nil {
		return "", false, err
	}
	object, reused, err := cas.EnsureFile(ctx, options.ArchivePath, module.Archive.SHA256)
	if err != nil {
		return "", false, fmt.Errorf("verify and cache Module archive: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return "", false, err
	}

	scope, name, _ := strings.Cut(strings.TrimPrefix(moduleID, "@"), "/")
	root, err := filepath.Abs(options.InstallRoot)
	if err != nil {
		return "", false, err
	}
	if err := ensureRealDirectory(root); err != nil {
		return "", false, err
	}
	scopePath := filepath.Join(root, "@"+scope)
	if err := ensureDirectoryChain(root, scopePath); err != nil {
		return "", false, err
	}
	modulePath := filepath.Join(scopePath, name)
	if err := ensureDirectoryChain(scopePath, modulePath); err != nil {
		return "", false, err
	}
	versionPath := filepath.Join(modulePath, module.Version)

	guard := filepath.Join(modulePath, ".install-"+module.Version+".guard")
	pin, err := runtimepin.Acquire(ctx, guard, runtimepin.Exclusive)
	if err != nil {
		return "", false, fmt.Errorf("lock Module installation: %w", err)
	}
	defer pin.Close()

	if info, statErr := os.Lstat(versionPath); statErr == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return "", false, fmt.Errorf("%w: installed Module destination is unsafe", ErrInvalidLock)
		}
		manifestPath := filepath.Join(versionPath, LocalManifestFile)
		manifest, readErr := readBoundedRegularFileAtRoot(versionPath, LocalManifestFile, maxLocalManifest)
		if readErr != nil {
			return "", false, fmt.Errorf("inspect existing Module installation: %w", readErr)
		}
		sum := sha256.Sum256(manifest)
		if "sha256:"+hex.EncodeToString(sum[:]) != module.Manifest.SHA256 {
			return "", false, fmt.Errorf("%w: existing installation %s@%s has different manifest bytes", ErrIntegrityConflict, moduleID, module.Version)
		}
		if err := verifyInstalledArtifacts(ctx, versionPath, moduleID, module); err != nil {
			return "", false, fmt.Errorf("verify existing Module installation: %w", err)
		}
		return versionPath, true, nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return "", false, statErr
	}

	stage, err := os.MkdirTemp(modulePath, ".install-stage-*")
	if err != nil {
		return "", false, err
	}
	defer os.RemoveAll(stage)
	limits := artifact.ArchiveLimits{MaxEntries: installMaxEntries, MaxTotalBytes: installMaxBytes, MaxFileBytes: installMaxFileBytes, MaxPathBytes: 4096, MaxPathDepth: 32}
	if err := artifact.ExtractTarGzContextWithLimits(ctx, object, stage, limits); err != nil {
		return "", false, fmt.Errorf("extract locked Module %s@%s: %w", moduleID, module.Version, err)
	}
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	manifestPath := filepath.Join(stage, LocalManifestFile)
	manifestBytes, err := readBoundedRegularFileAtRoot(stage, LocalManifestFile, maxLocalManifest)
	if err != nil {
		return "", false, fmt.Errorf("read extracted Module manifest: %w", err)
	}
	sum := sha256.Sum256(manifestBytes)
	if "sha256:"+hex.EncodeToString(sum[:]) != module.Manifest.SHA256 {
		return "", false, fmt.Errorf("%w: extracted Module manifest digest differs from lock", artifact.ErrChecksumMismatch)
	}
	var manifest localModuleManifest
	decoder := json.NewDecoder(strings.NewReader(string(manifestBytes)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return "", false, fmt.Errorf("%w: decode extracted manifest: %v", ErrInvalidLock, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return "", false, fmt.Errorf("%w: trailing data in extracted manifest", ErrInvalidLock)
	}
	if manifest.APIVersion != "xiron/module/v1" || manifest.Kind != "module" ||
		manifest.Metadata.Name != moduleID || manifest.Metadata.Version != module.Version {
		return "", false, fmt.Errorf("%w: extracted manifest identity does not match lock entry", ErrInvalidLock)
	}
	if len(manifest.Executors) != len(module.Executors) {
		return "", false, fmt.Errorf("%w: extracted Executor set differs from lock", ErrInvalidLock)
	}
	for executorID, lockedExecutor := range module.Executors {
		packaged, exists := manifest.Executors[executorID]
		if !exists || packaged.Runtime.Protocol != lockedExecutor.Protocol ||
			packaged.Runtime.Kind != lockedExecutor.Runtime || len(packaged.Artifacts) != len(lockedExecutor.Artifacts) {
			return "", false, fmt.Errorf("%w: extracted Executor %s metadata differs from lock", ErrInvalidLock, executorID)
		}
		for target, digest := range lockedExecutor.Artifacts {
			packagedArtifact, exists := packaged.Artifacts[target]
			if !exists || packagedArtifact.SHA256 != digest || packagedArtifact.Path == "" ||
				strings.Contains(packagedArtifact.Path, "\\") || strings.HasPrefix(packagedArtifact.Path, "/") ||
				!filepath.IsLocal(filepath.FromSlash(packagedArtifact.Path)) {
				return "", false, fmt.Errorf("%w: extracted Executor %s target %s differs from lock", ErrInvalidLock, executorID, target)
			}
			actual, err := digestArtifactAtRoot(ctx, stage, packagedArtifact.Path)
			if err != nil {
				return "", false, fmt.Errorf("verify packaged Executor artifact %s: %w", target, err)
			}
			if actual != digest {
				return "", false, fmt.Errorf("%w: Executor artifact %s digest differs from lock", artifact.ErrChecksumMismatch, target)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	if err := publishInstallStage(modulePath, stage, module.Version); err != nil {
		if info, statErr := os.Lstat(versionPath); statErr == nil && info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
			return "", false, fmt.Errorf("%w: installation destination appeared concurrently", ErrIntegrityConflict)
		}
		return "", false, fmt.Errorf("publish installed Module: %w", err)
	}
	return versionPath, reused, nil
}

// publishInstallStage renames a completed staging directory through an open
// directory handle. This anchors publication to the module directory inode and
// prevents a replaced path ancestor from redirecting the final rename.
func publishInstallStage(modulePath, stagePath, version string) error {
	if version == "" || !filepath.IsLocal(version) || filepath.Base(version) != version {
		return fmt.Errorf("%w: invalid installation version path", ErrInvalidLock)
	}
	moduleRoot, err := os.OpenRoot(modulePath)
	if err != nil {
		return fmt.Errorf("open Module installation directory: %w", err)
	}
	defer moduleRoot.Close()

	stageAbs, err := filepath.Abs(stagePath)
	if err != nil {
		return err
	}
	moduleAbs, err := filepath.Abs(modulePath)
	if err != nil {
		return err
	}
	if filepath.Dir(stageAbs) != filepath.Clean(moduleAbs) || !strings.HasPrefix(filepath.Base(stageAbs), ".install-stage-") {
		return fmt.Errorf("%w: staging directory is outside Module installation directory", ErrInvalidLock)
	}
	if err := moduleRoot.Rename(filepath.Base(stageAbs), version); err != nil {
		return fmt.Errorf("publish installed Module: %w", err)
	}
	return nil
}

func ensureRealDirectory(path string) error {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	absolute = filepath.Clean(absolute)
	volume := filepath.VolumeName(absolute)
	current := volume + string(os.PathSeparator)
	remaining := strings.TrimPrefix(absolute, current)
	for _, component := range strings.Split(remaining, string(os.PathSeparator)) {
		if component == "" || component == "." {
			continue
		}
		current = filepath.Join(current, component)
		if err := os.Mkdir(current, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
		info, err := os.Lstat(current)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return fmt.Errorf("%w: directory component %s is not a real directory", ErrInvalidLock, current)
		}
	}
	return nil
}

func ensureDirectoryChain(parent, child string) error {
	relative, err := filepath.Rel(parent, child)
	if err != nil || !filepath.IsLocal(relative) {
		return fmt.Errorf("%w: invalid installation path", ErrInvalidLock)
	}
	if err := os.Mkdir(child, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := os.Lstat(child)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: installation path %s is not a real directory", ErrInvalidLock, child)
	}
	return nil
}

// readBoundedRegularFileAtRoot reads a regular file relative to an opened
// directory handle. Every path component is inspected without following
// symlinks, and the final opened file is compared with the inspected inode.
func readBoundedRegularFileAtRoot(rootPath, relative string, limit int64) ([]byte, error) {
	raw := filepath.FromSlash(relative)
	clean := filepath.Clean(raw)
	if relative == "" || !filepath.IsLocal(raw) || clean != raw || clean == "." || limit < 0 {
		return nil, fmt.Errorf("%w: invalid bounded file path or limit", ErrInvalidLock)
	}
	root, err := os.OpenRoot(rootPath)
	if err != nil {
		return nil, fmt.Errorf("open bounded file root: %w", err)
	}
	defer root.Close()

	components := strings.Split(clean, string(os.PathSeparator))
	current := ""
	var expected os.FileInfo
	for index, component := range components {
		if component == "" || component == "." || component == ".." {
			return nil, fmt.Errorf("%w: invalid bounded file path component", ErrInvalidLock)
		}
		if current == "" {
			current = component
		} else {
			current = filepath.Join(current, component)
		}
		expected, err = root.Lstat(current)
		if err != nil {
			return nil, err
		}
		if expected.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("%w: bounded file path contains symlink %s", ErrInvalidLock, current)
		}
		if index == len(components)-1 {
			if !expected.Mode().IsRegular() || expected.Size() > limit {
				return nil, fmt.Errorf("file is not a bounded regular file")
			}
		} else if !expected.IsDir() {
			return nil, fmt.Errorf("%w: bounded file parent is not a directory: %s", ErrInvalidLock, current)
		}
	}

	file, err := root.Open(clean)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(expected, opened) {
		return nil, fmt.Errorf("%w: bounded file changed while opening", ErrInvalidLock)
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

// digestArtifactAtRoot verifies and hashes an artifact through an opened
// os.Root. All component checks and the final open are relative to the same
// directory handle, preventing path traversal outside the installation and
// detecting replacement of the final file between inspection and open.
func digestArtifactAtRoot(ctx context.Context, rootPath, relative string) (string, error) {
	if ctx == nil {
		return "", errors.New("artifact verification context is nil")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	raw := filepath.FromSlash(relative)
	clean := filepath.Clean(raw)
	if relative == "" || !filepath.IsLocal(raw) || clean != raw || clean == "." {
		return "", fmt.Errorf("%w: artifact path escapes installation root", ErrInvalidLock)
	}
	root, err := os.OpenRoot(rootPath)
	if err != nil {
		return "", fmt.Errorf("open artifact root: %w", err)
	}
	defer root.Close()

	components := strings.Split(clean, string(os.PathSeparator))
	current := ""
	var expected os.FileInfo
	for index, component := range components {
		if component == "" || component == "." || component == ".." {
			return "", fmt.Errorf("%w: invalid artifact path component", ErrInvalidLock)
		}
		if current == "" {
			current = component
		} else {
			current = filepath.Join(current, component)
		}
		expected, err = root.Lstat(current)
		if err != nil {
			return "", err
		}
		if expected.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: artifact path contains symlink %s", ErrInvalidLock, current)
		}
		if index == len(components)-1 {
			if !expected.Mode().IsRegular() {
				return "", fmt.Errorf("%w: artifact is not a regular file", ErrInvalidLock)
			}
		} else if !expected.IsDir() {
			return "", fmt.Errorf("%w: artifact parent is not a directory: %s", ErrInvalidLock, current)
		}
	}

	file, err := root.Open(clean)
	if err != nil {
		return "", err
	}
	opened, statErr := file.Stat()
	if statErr != nil {
		_ = file.Close()
		return "", statErr
	}
	if !opened.Mode().IsRegular() || !os.SameFile(expected, opened) {
		_ = file.Close()
		return "", fmt.Errorf("%w: artifact changed while opening", ErrInvalidLock)
	}

	hash := sha256.New()
	buffer := make([]byte, 128*1024)
	for {
		if err := ctx.Err(); err != nil {
			_ = file.Close()
			return "", err
		}
		n, readErr := file.Read(buffer)
		if n > 0 {
			if _, err := hash.Write(buffer[:n]); err != nil {
				_ = file.Close()
				return "", err
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			_ = file.Close()
			return "", readErr
		}
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	return "sha256:" + hex.EncodeToString(hash.Sum(nil)), nil
}

func verifyInstalledArtifacts(ctx context.Context, root, moduleID string, module Module) error {
	manifestPath := filepath.Join(root, LocalManifestFile)
	manifestBytes, err := readBoundedRegularFileAtRoot(root, LocalManifestFile, maxLocalManifest)
	if err != nil {
		return err
	}
	var manifest localModuleManifest
	decoder := json.NewDecoder(strings.NewReader(string(manifestBytes)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return fmt.Errorf("%w: decode installed manifest: %v", ErrInvalidLock, err)
	}
	if manifest.APIVersion != "xiron/module/v1" || manifest.Kind != "module" ||
		manifest.Metadata.Name != moduleID || manifest.Metadata.Version != module.Version ||
		len(manifest.Executors) != len(module.Executors) {
		return fmt.Errorf("%w: installed manifest identity or Executor set differs from lock", ErrInvalidLock)
	}
	for executorID, lockedExecutor := range module.Executors {
		packaged, exists := manifest.Executors[executorID]
		if !exists || packaged.Runtime.Protocol != lockedExecutor.Protocol ||
			packaged.Runtime.Kind != lockedExecutor.Runtime || len(packaged.Artifacts) != len(lockedExecutor.Artifacts) {
			return fmt.Errorf("%w: installed Executor %s metadata differs from lock", ErrInvalidLock, executorID)
		}
		for target, digest := range lockedExecutor.Artifacts {
			packagedArtifact, exists := packaged.Artifacts[target]
			if !exists || packagedArtifact.SHA256 != digest || packagedArtifact.Path == "" ||
				strings.Contains(packagedArtifact.Path, "\\") || strings.HasPrefix(packagedArtifact.Path, "/") ||
				!filepath.IsLocal(filepath.FromSlash(packagedArtifact.Path)) {
				return fmt.Errorf("%w: installed Executor %s target %s differs from lock", ErrInvalidLock, executorID, target)
			}
			actual, err := digestArtifactAtRoot(ctx, root, packagedArtifact.Path)
			if err != nil {
				return fmt.Errorf("verify installed Executor artifact %s: %w", target, err)
			}
			if actual != digest {
				return fmt.Errorf("%w: installed Executor artifact %s digest differs from lock", artifact.ErrChecksumMismatch, target)
			}
		}
	}
	return ctx.Err()
}
