package modulelock

import (
	"context"
	"fmt"
	"strings"
)

// NewLocalArchiveResolver creates an archive resolver for the supplied local
// registries. It dispatches strictly by the source identity stored in the
// lockfile; it never searches for a newer release or falls back to another
// registry when provenance does not match.
func NewLocalArchiveResolver(registries ...*LocalRegistry) (ArchiveResolver, error) {
	byName := make(map[string]*LocalRegistry, len(registries))
	for _, registry := range registries {
		if registry == nil || registry.Name() == "" {
			return nil, fmt.Errorf("local Module registry is not initialized")
		}
		if _, exists := byName[registry.Name()]; exists {
			return nil, fmt.Errorf("duplicate local Module registry %q", registry.Name())
		}
		byName[registry.Name()] = registry
	}
	return func(ctx context.Context, id string, module Module) (string, error) {
		if module.Source.Type != "local" {
			return "", fmt.Errorf("locked Module %s@%s uses unsupported local archive source %q", id, module.Version, module.Source.Type)
		}
		identity := strings.TrimPrefix(module.Source.Identity, "local:")
		registryName, _, ok := strings.Cut(identity, "/")
		if !ok || registryName == "" {
			return "", fmt.Errorf("%w: malformed local source identity for %s@%s", ErrInvalidLock, id, module.Version)
		}
		registry := byName[registryName]
		if registry == nil {
			return "", fmt.Errorf("local Module registry %q required by %s@%s is not configured", registryName, id, module.Version)
		}
		return registry.ArchivePath(ctx, id, module)
	}, nil
}

// InstallLockedFromLocalRegistries restores an entire lock using only the
// configured local registry roots. This is the deterministic offline path;
// remote sources fail explicitly instead of triggering network resolution.
func InstallLockedFromLocalRegistries(ctx context.Context, lock Lock, options InstallOptions, registries ...*LocalRegistry) ([]InstalledModule, error) {
	resolve, err := NewLocalArchiveResolver(registries...)
	if err != nil {
		return nil, err
	}
	return InstallLockedGraph(ctx, lock, options, resolve)
}
