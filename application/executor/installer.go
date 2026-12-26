package executor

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
	"strings"

	"github.com/xiron-runtime/xiron/application/internal/artifact"
	executorrt "github.com/xiron-runtime/xiron/shared/types/executor"
)

// Installer turns a resolved Package into an Installed executor using the
// store. Installation is atomic: everything happens in a staging directory
// inside the store, and the executor only becomes visible after a final
// rename.
//
//	stage        → materialize → sanitize runtime.json → digest staged tree
//	             → write install.json → rename
//	rename       → <root>/<owner>/<...segments>/<version>/<digest>/   (only now installed)
type Installer struct {
	Store      Store
	Downloader Downloader

	// Observer receives installation progress events. A nil observer keeps
	// installation silent.
	Observer Observer

	// ArchiveLimits is an optional host-owned ceiling applied before and during
	// archive extraction. Zero fields retain legacy unlimited behavior.
	ArchiveLimits ArchiveLimits
}

// InstallResult reports what happened.
type InstallResult struct {
	Installed *Installed
	// AlreadyPresent is true when the exact version was already installed and
	// the staged tree reproduced its identity, so nothing was committed.
	AlreadyPresent bool
}

// Install materializes pkg into the store, returning the installed record.
// The exact version already being installed is not an error when the staged
// tree reproduces the installed identity.
func (i *Installer) Install(ctx context.Context, pkg *Package) (*InstallResult, error) {
	return i.install(ctx, pkg, false)
}

// Replace performs the same complete staging and validation as Install, but
// atomically activates the candidate digest after it has been committed. The
// previous immutable generation remains available to existing readers.
func (i *Installer) Replace(ctx context.Context, pkg *Package) (*InstallResult, error) {
	return i.install(ctx, pkg, true)
}

func (i *Installer) install(ctx context.Context, pkg *Package, replace bool) (*InstallResult, error) {
	if pkg == nil {
		return nil, fmt.Errorf("package is nil")
	}

	notify(i.Observer, func(o Observer) { o.Installing(*pkg) })

	stage, err := i.Store.Stage()
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(stage)

	// 1. Materialize the artifact into the staging directory.
	if err := i.materialize(ctx, pkg, stage); err != nil {
		return nil, fmt.Errorf("install executor %s@%s: %w", pkg.Type, pkg.Version, err)
	}
	// Preserve the transport-object identity separately from the installed tree digest.
	artifactPath := filepath.Join(stage, ".artifact")
	if artifactInfo, statErr := os.Lstat(artifactPath); statErr == nil && artifactInfo.Mode().IsRegular() {
		pkg.ArtifactDigest, err = artifact.DigestFileContext(ctx, artifactPath)
		if err != nil {
			return nil, fmt.Errorf("digest staged executor archive: %w", err)
		}
	} else if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return nil, fmt.Errorf("inspect staged executor archive: %w", statErr)
	} else {
		pkg.ArtifactDigest = ""
	}

	// 2. runtime.json must be present and authoritative.
	manifestDir := stage
	manifestPath := filepath.Join(stage, executorrt.ManifestFile)

	if pkg.Manifest != nil {
		if err := os.WriteFile(manifestPath, pkg.Manifest, 0o644); err != nil {
			return nil, err
		}
	} else if _, err := os.Stat(manifestPath); err != nil {
		return nil, fmt.Errorf("%w: runtime.json not found in package payload", ErrManifestInvalid)
	}

	m, err := ReadManifest(manifestPath)
	if err != nil {
		return nil, err
	}

	// Persist the sanitized manifest back over the payload copy: authoring-time
	// build/artifact hints are authoring concerns, not installed-runtime
	// contract. An installed executor carries identity, runtime, capabilities,
	// capabilities, and platforms only.
	if err := writeManifestSanitized(manifestPath, m); err != nil {
		return nil, err
	}

	// Reconcile the manifest identity with the identity resolved from the
	// registry so a mismatched asset cannot masquerade as another executor.
	// This runs for every payload form: a separate registry-fetched manifest
	// and an archive-internal runtime.json must both agree with the resolved
	// (type, version).
	if m.Metadata.Name != "" && m.Metadata.Name != pkg.Type {
		return nil, fmt.Errorf("%w: executor manifest carries name %q, require %q", ErrManifestInvalid, m.Metadata.Name, pkg.Type)
	}
	if m.Metadata.Version != "" && !versionMatches(m.Metadata.Version, pkg.Version) {
		return nil, fmt.Errorf("%w: executor manifest declares version %q, require %q", ErrManifestInvalid, m.Metadata.Version, pkg.Version)
	}

	// 3. Resolve the concrete entrypoint (may differ from the package manifest
	// when the payload is a single binary rather than a pre-extracted dir).
	entrypoint, err := i.resolveEntrypoint(pkg, stage, m.Runtime.Entrypoint)
	if err != nil {
		return nil, err
	}

	// 3.5. The materialized entrypoint must agree with the declared runtime
	// type so a mismatched package is rejected before any execution.
	if err := assertRuntimeConsistency(stage, m.Runtime.Type, entrypoint); err != nil {
		return nil, err
	}

	// 4. Compute identity from the staged tree. install.json is generated
	// below and is deliberately excluded: it records this digest and must not
	// contribute to it. Every other staged file, including the sanitized
	// runtime.json, is covered by artifact.DigestTree.
	if err := os.Remove(filepath.Join(stage, executorrt.InstallFile)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	digest, err := artifact.DigestTreeContext(ctx, stage)
	if err != nil {
		return nil, fmt.Errorf("compute digest for %s@%s: %w", pkg.Type, pkg.Version, err)
	}

	// Idempotency and conflict detection use the staged identity, never a
	// caller-supplied digest. This also makes an exact reinstall compare the
	// actual tree it would commit.
	if existing, err := i.Store.Get(ctx, pkg.Type, pkg.Version); err == nil && existing != nil {
		if verifyErr := VerifyInstalled(ctx, i.Store, existing); verifyErr != nil {
			return nil, fmt.Errorf("verify installed executor %s@%s: %w", pkg.Type, pkg.Version, verifyErr)
		}
		if _, supported := i.Store.(IntegrityVerifier); !supported {
			storedDigest, verifyErr := artifact.DigestTreeExcludingContext(ctx, existing.RootDir, executorrt.InstallFile)
			if verifyErr != nil {
				return nil, fmt.Errorf("verify installed executor %s@%s: %w", pkg.Type, pkg.Version, verifyErr)
			}
			if storedDigest != existing.Digest {
				return nil, fmt.Errorf("%w: installed executor %s@%s has digest %s but its stored content hashes to %s", ErrIntegrityConflict, pkg.Type, pkg.Version, existing.Digest, storedDigest)
			}
		}
		if existing.Digest == digest {
			notify(i.Observer, func(o Observer) {
				o.Installed(InstallResult{Installed: existing, AlreadyPresent: true})
			})
			return &InstallResult{Installed: existing, AlreadyPresent: true}, nil
		}
		if !replace {
			return nil, fmt.Errorf("%w: %s@%s already installed with digest %s, refusing to replace with %s",
				ErrIntegrityConflict, pkg.Type, pkg.Version, existing.Digest, digest)
		}
	} else if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("resolve currently active executor %s@%s: %w", pkg.Type, pkg.Version, err)
	}
	pkg.Digest = digest

	// 5. Derive the final installed directory from the staged digest and
	// write the install record with final paths. The record is complete
	// before the rename, so the committed directory is never rewritten in
	// place.
	finalDir, err := i.Store.InstalledDir(pkg.Type, pkg.Version, pkg.Digest)
	if err != nil {
		return nil, err
	}

	rec := RecordFor(&Installed{
		Type:           pkg.Type,
		Version:        pkg.Version,
		Digest:         pkg.Digest,
		ArtifactDigest: pkg.ArtifactDigest,
		Registry:       pkg.Registry,
		Platform:       PlatformForRuntime(m.Runtime.Type),
		RootDir:        finalDir,
		ManifestPath:   filepath.Join(finalDir, ManifestFile),
		ArtifactPath:   finalDir,
		Runtime: RuntimeSpec{
			Type:       m.Runtime.Type,
			Entrypoint: entrypoint,
			Protocol:   m.Runtime.Protocol,
			MaxWorkers: m.Runtime.MaxWorkers,
		},
		Capabilities: m.Capabilities,
		Features:     m.Features,
	})
	if err := WriteInstallRecord(filepath.Join(manifestDir, InstallFile), rec); err != nil {
		return nil, err
	}

	// 6. Atomic commit: rename the staging directory into its final
	// content-addressed location. The install record already carries the
	// final paths, so no post-rename rewrite is needed.
	var installed *Installed
	if replace {
		installed, err = i.Store.Replace(ctx, stage, pkg.Type, pkg.Version, pkg.Digest)
	} else {
		installed, err = i.Store.Commit(ctx, stage, pkg.Type, pkg.Version, pkg.Digest)
	}
	if errors.Is(err, ErrAlreadyInstalled) {
		// Another installer may have committed the same digest after our
		// initial read. Treat that race as idempotent success, but never hide
		// a different active digest.
		current, getErr := i.Store.Get(ctx, pkg.Type, pkg.Version)
		if getErr == nil && current.Digest == pkg.Digest {
			notify(i.Observer, func(o Observer) {
				o.Installed(InstallResult{Installed: current, AlreadyPresent: true})
			})
			return &InstallResult{Installed: current, AlreadyPresent: true}, nil
		}
	}
	if err != nil {
		return nil, err
	}
	installed.Runtime.Entrypoint = entrypoint

	notify(i.Observer, func(o Observer) {
		o.Installed(InstallResult{Installed: installed})
	})

	return &InstallResult{Installed: installed}, nil
}

// writeManifestSanitized re-encodes path from a sanitized copy of m.
func writeManifestSanitized(path string, m *executorrt.Manifest) error {
	san := m.Sanitized()
	data, err := json.MarshalIndent(san, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

// notify invokes f against the observer, if any. It lives here as a package
// helper so both Installer and Resolver can stay readable.
func notify(o Observer, f func(Observer)) {
	if o != nil {
		f(o)
	}
}

// materialize downloads (or copies) the artifact and lays it into stage.
func (i *Installer) materialize(ctx context.Context, pkg *Package, stage string) error {
	if pkg.Artifact.URL == "" {
		// A package with no artifact (e.g. a source-only or local layout)
		// must carry the runtime.json itself via pkg.Manifest.
		return nil
	}

	dst := filepath.Join(stage, ".artifact")

	if i.Downloader == nil {
		return fmt.Errorf("no downloader configured")
	}

	cache, err := artifact.NewFileCAS(filepath.Join(i.Store.Root(), ".objects", "archives"))
	if err != nil {
		return err
	}
	cacheHit := false
	if strings.TrimSpace(pkg.Artifact.SHA256) != "" {
		cachedPath, found, lookupErr := cache.Lookup(ctx, pkg.Artifact.SHA256)
		if lookupErr != nil && !errors.Is(lookupErr, artifact.ErrChecksumMismatch) {
			return lookupErr
		}
		if found {
			// Stage a hard link rather than copying the object bytes. The
			// installed-tree contract retains .artifact, and the store root
			// and staging directory share a filesystem by construction.
			if err := os.Link(cachedPath, dst); err != nil {
				return fmt.Errorf("link verified archive cache object into install stage: %w", err)
			}
			cacheHit = true
		}
	}
	if !cacheHit {
		if err := i.Downloader.Download(ctx, pkg.Artifact.URL, dst); err != nil {
			return err
		}
	}

	info, err := os.Lstat(dst)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: downloaded artifact is a symbolic link", artifact.ErrManifestInvalid)
	}
	if !info.IsDir() && !info.Mode().IsRegular() {
		return fmt.Errorf("%w: downloaded artifact is not a regular file or directory", artifact.ErrManifestInvalid)
	}

	// Transport checksum verification stays separate from installed-tree
	// identity: it validates the downloaded bytes, not the staged tree.
	if !info.IsDir() {
		if pkg.Artifact.SHA256 != "" {
			if err := VerifySHA256(dst, pkg.Artifact.SHA256); err != nil {
				return err
			}
		}

		// SHA256SUMS verification: if a SHA256SUMS file is present alongside
		// the downloaded artifact, read and enforce it. Local authoring
		// artifacts may omit SHA256SUMS; GitHub artifacts without an embedded
		// checksum must provide it.
		sumsPath := filepath.Join(filepath.Dir(dst), "SHA256SUMS")
		if !cacheHit {
			if _, err := os.Stat(sumsPath); err == nil {
				if pkg.Registry == "github" {
					if err := enforceSHA256SUMS(ctx, dst, sumsPath, pkg); err != nil {
						return err
					}
				}
			} else if pkg.Registry == "github" && pkg.Artifact.SHA256 == "" {
				return fmt.Errorf("%w: GitHub-sourced package %s@%s has no SHA256SUMS and no embedded checksum", ErrChecksumMismatch, pkg.Type, pkg.Version)
			}
		}

		// Promote downloaded package bytes into the shared immutable archive
		// cache only after transport checks have succeeded. Subsequent installs
		// can use the verified digest hit without another network or file copy.
		if !cacheHit {
			if _, _, err := cache.EnsureFile(ctx, dst, pkg.Artifact.SHA256); err != nil {
				return fmt.Errorf("cache downloaded executor artifact: %w", err)
			}
		}

		if IsArchive(dst) {
			if err := ExtractTarGzContextWithLimits(ctx, dst, stage, i.ArchiveLimits); err != nil {
				return fmt.Errorf("extract artifact archive: %w", err)
			}
			return nil
		} else {
			// Single binary: place it next to the manifest.
			return placeBinary(ctx, dst, stage, fileNameOf(pkg))
		}
	}
	// Directory payload: copy its contents into the staging root.
	return copyDirStage(ctx, dst, stage)
}

// validateInstallRelativePath applies the shared ValidatePathSegment rule to
// every component of a slash-joined path before it is joined to the staging
// root. It keeps installer path resolution aligned with manifest validation.
func validateInstallRelativePath(path string) error {
	if path == "" {
		return fmt.Errorf("path is empty")
	}
	if strings.HasPrefix(path, "/") {
		return fmt.Errorf("path %q is absolute", path)
	}
	for _, segment := range strings.Split(path, "/") {
		if err := executorrt.ValidatePathSegment(segment); err != nil {
			return fmt.Errorf("path %q: %w", path, err)
		}
	}
	return nil
}

func (i *Installer) resolveEntrypoint(pkg *Package, stage, manifestEntrypoint string) (string, error) {
	if manifestEntrypoint != "" {
		if err := validateInstallRelativePath(manifestEntrypoint); err != nil {
			return "", fmt.Errorf("%w: entrypoint %q: %v", ErrManifestInvalid, manifestEntrypoint, err)
		}
		p := filepath.Join(stage, filepath.FromSlash(manifestEntrypoint))
		if _, err := os.Stat(p); err == nil {
			return filepath.ToSlash(manifestEntrypoint), nil
		}
	}

	// Fall back to the artifact's own binary name (covers single-binary
	// packages whose manifest entrypoint did not match the file name).
	name := fileNameOf(pkg)
	if name != "" {
		if err := validateInstallRelativePath(name); err != nil {
			return "", fmt.Errorf("%w: artifact entrypoint %q: %v", ErrManifestInvalid, name, err)
		}
		if _, err := os.Stat(filepath.Join(stage, name)); err == nil {
			return name, nil
		}
	}

	return "", fmt.Errorf("%w: entrypoint %q not materialized", ErrManifestInvalid, manifestEntrypoint)
}

func placeBinary(ctx context.Context, src, stage, name string) error {
	if name == "" {
		return fmt.Errorf("cannot place binary artifact: no file name")
	}
	// This name becomes a path inside stage; validate before any write.
	if err := validateInstallRelativePath(name); err != nil {
		return fmt.Errorf("%w: artifact name %q: %v", ErrManifestInvalid, name, err)
	}
	return artifact.CopyFileContext(ctx, src, filepath.Join(stage, filepath.FromSlash(name)), 0o755)
}

func copyDirStage(ctx context.Context, src, stage string) error {
	// Keep the downloaded .artifact tree in the staging directory. It is part
	// of the established V1 installed-tree path/content digest, so materialize
	// its contents without moving or removing the transport copy.
	return artifact.CopyDirContext(ctx, src, stage)
}

func fileNameOf(pkg *Package) string {
	if name := strings.TrimSpace(pkg.Artifact.Name); name != "" {
		return name
	}
	return FileName(pkg.Artifact.URL)
}

// enforceSHA256SUMS reads the SHA256SUMS file next to the artifact at dst
// and verifies the archive's SHA-256 digest matches the expected checksum.
// It returns a clear error for missing, malformed, or mismatched checksums.
// caller must ensure sumsPath points to an existing file.
func enforceSHA256SUMS(ctx context.Context, dst, sumsPath string, pkg *Package) error {
	data, err := os.ReadFile(sumsPath)
	if err != nil {
		return fmt.Errorf("%w: read SHA256SUMS %s: %v", ErrChecksumMismatch, sumsPath, err)
	}

	// Parse the standard sha256sum format: <hex>  <filename>
	// we expect exactly one line; ignore trailing/leading whitespace.
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) == 0 {
		return fmt.Errorf("%w: SHA256SUMS %s is empty", ErrChecksumMismatch, sumsPath)
	}

	line := lines[0]
	parts := strings.SplitN(line, "  ", 2)
	if len(parts) != 2 {
		return fmt.Errorf("%w: malformed SHA256SUMS line %q in %s", ErrChecksumMismatch, line, sumsPath)
	}

	expectedHex := strings.TrimSpace(parts[0])

	// Verify the expected hash has valid syntax
	if len(expectedHex) != sha256.Size*2 {
		return fmt.Errorf("%w: expected sha256 %q has wrong length %d", ErrChecksumMismatch, expectedHex, len(expectedHex))
	}
	if _, err := hex.DecodeString(expectedHex); err != nil {
		return fmt.Errorf("%w: expected sha256 %q is not valid hex: %v", ErrChecksumMismatch, expectedHex, err)
	}

	// Compute the actual digest of the artifact
	actual, err := artifact.DigestFileContext(ctx, dst)
	if err != nil {
		return fmt.Errorf("%w: compute digest of %s: %v", ErrChecksumMismatch, dst, err)
	}

	// Strip "sha256:" prefix if present for comparison
	got := strings.TrimPrefix(actual, "sha256:")
	want := expectedHex

	if !strings.EqualFold(got, want) {
		return fmt.Errorf("%w: %s SHA256SUMS %s got %s want %s", ErrChecksumMismatch, dst, sumsPath, got, want)
	}

	return nil
}

// wasmMagic is the 4-byte WebAssembly module header (\0asm).
var wasmMagic = []byte{0x00, 'a', 's', 'm'}

// versionMatches compares two semantic versions tolerating a leading "v"
// (GitHub release tags conventionally carry one).
func versionMatches(a, b string) bool {
	trim := func(s string) string { return strings.TrimPrefix(strings.TrimSpace(s), "v") }
	return trim(a) == trim(b)
}

// assertRuntimeConsistency fast-fails an install when the materialized
// entrypoint contradicts the manifest's runtime type: a WASM runtime must
// back a WASM module and a process runtime must not. The check is advisory
// (a module's header is not proof of correct behavior) but rejects the
// overwhelmingly common mismatch of shipping the wrong artifact kind. Kinds
// whose artifacts are not files (container, remote) are skipped.
func assertRuntimeConsistency(root, runtimeType, entrypoint string) error {
	if runtimeType != executorrt.RuntimeKindProcess && runtimeType != executorrt.RuntimeKindWasm {
		return nil
	}

	f, err := os.Open(filepath.Join(root, filepath.FromSlash(entrypoint)))
	if err != nil {
		return fmt.Errorf("%w: entrypoint %q not materialized: %v", ErrManifestInvalid, entrypoint, err)
	}
	defer f.Close()

	head := make([]byte, len(wasmMagic))
	n, _ := io.ReadFull(f, head)
	isWasm := n == len(wasmMagic) && bytes.Equal(head, wasmMagic)

	switch {
	case runtimeType == executorrt.RuntimeKindWasm && !isWasm:
		return fmt.Errorf("%w: runtime type is %q but entrypoint %q is not a WebAssembly module", ErrManifestInvalid, runtimeType, entrypoint)
	case runtimeType == executorrt.RuntimeKindProcess && isWasm:
		return fmt.Errorf("%w: runtime type is %q but entrypoint %q is a WebAssembly module; declare runtime type %q or ship a native binary", ErrManifestInvalid, runtimeType, entrypoint, executorrt.RuntimeKindWasm)
	}
	return nil
}
