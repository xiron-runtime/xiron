package executor

import (
	"context"
	"errors"

	"github.com/xiron-runtime/xiron/application/internal/artifact"
)

// ArchiveLimits bounds archive metadata and expanded payloads during installation.
// Zero fields preserve compatibility and disable that individual ceiling.
type ArchiveLimits struct {
	MaxEntries    int
	MaxTotalBytes int64
	MaxFileBytes  int64
	MaxPathBytes  int
	MaxPathDepth  int
}

var (
	// ErrArchiveLimitExceeded reports a host-configured archive resource ceiling violation.
	ErrArchiveLimitExceeded = artifact.ErrArchiveLimitExceeded
)

// IsArchive reports whether path is a gzip-compressed tarball.
func IsArchive(path string) bool {
	return artifact.IsArchive(path)
}

// ExtractTarGz extracts a .tar.gz archive into dst. When every entry shares a
// single top-level directory (the common release layout: <name>-v1.2.0/...)
// that directory is stripped so the payload lands directly in dst. Path
// traversal outside dst is rejected with ErrManifestInvalid.
func ExtractTarGz(archivePath, dst string) error {
	return ExtractTarGzWithLimits(archivePath, dst, ArchiveLimits{})
}

// ExtractTarGzWithLimits applies host-owned limits while preserving the archive
// validation and destination-confinement guarantees of ExtractTarGz.
func ExtractTarGzWithLimits(archivePath, dst string, limits ArchiveLimits) error {
	return ExtractTarGzContextWithLimits(context.Background(), archivePath, dst, limits)
}

// ExtractTarGzContextWithLimits extracts with cancellation and host-owned limits.
func ExtractTarGzContextWithLimits(ctx context.Context, archivePath, dst string, limits ArchiveLimits) error {
	internal := artifact.ArchiveLimits{MaxEntries: limits.MaxEntries, MaxTotalBytes: limits.MaxTotalBytes, MaxFileBytes: limits.MaxFileBytes, MaxPathBytes: limits.MaxPathBytes, MaxPathDepth: limits.MaxPathDepth}
	if err := artifact.ExtractTarGzContextWithLimits(ctx, archivePath, dst, internal); err != nil {
		if errors.Is(err, artifact.ErrManifestInvalid) {
			return ErrManifestInvalid
		}
		return err
	}
	return nil
}
