package modulelock

import (
	"context"
	"errors"
	"fmt"
	"sort"
)

// ArchiveResolver maps immutable lock provenance to the local archive bytes
// available for installation. Implementations may use a local registry, a
// previously downloaded cache, or a remote source adapter. It must not resolve
// versions: the supplied Module is already selected by the lockfile.
type ArchiveResolver func(context.Context, string, Module) (string, error)

// InstalledModule describes one successfully restored lock entry.
type InstalledModule struct {
	ID      string
	Version string
	Path    string
	Reused  bool
}

// InstallLockedGraph restores every Module in dependency-first order. The
// resolver is called once per lock entry and receives its exact immutable
// selection. Earlier successful installations remain valid if a later source
// fails; no lockfile or installed version is rewritten.
func InstallLockedGraph(ctx context.Context, lock Lock, options InstallOptions, resolve ArchiveResolver) ([]InstalledModule, error) {
	if ctx == nil {
		return nil, errors.New("Module installation context is nil")
	}
	if resolve == nil {
		return nil, errors.New("Module archive resolver is nil")
	}
	if err := lock.Validate(); err != nil {
		return nil, err
	}
	order, err := InstallationOrder(lock)
	if err != nil {
		return nil, err
	}
	archives := make(map[string]string, len(order))
	for _, id := range order {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		module := lock.Modules[id]
		archive, err := resolve(ctx, id, module)
		if err != nil {
			return nil, fmt.Errorf("resolve locked archive for %s@%s: %w", id, module.Version, err)
		}
		if archive == "" {
			return nil, fmt.Errorf("resolve locked archive for %s@%s: empty archive path", id, module.Version)
		}
		archives[id] = archive
	}

	installed := make([]InstalledModule, 0, len(order))
	for _, id := range order {
		if err := ctx.Err(); err != nil {
			return installed, err
		}
		module := lock.Modules[id]
		path, reused, err := InstallLocked(ctx, lock, id, InstallOptions{
			ArchivePath: archives[id],
			CASRoot:     options.CASRoot,
			InstallRoot: options.InstallRoot,
		})
		if err != nil {
			return installed, fmt.Errorf("install locked Module %s@%s: %w", id, module.Version, err)
		}
		installed = append(installed, InstalledModule{
			ID: id, Version: module.Version, Path: path, Reused: reused,
		})
	}
	return installed, nil
}

// InstallationOrder returns a deterministic dependency-first order for every
// Module in a validated lock. Dependencies always precede their dependants;
// unrelated Modules are ordered by canonical ID.
func InstallationOrder(lock Lock) ([]string, error) {
	if err := lock.Validate(); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(lock.Modules))
	for id := range lock.Modules {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	state := make(map[string]uint8, len(ids))
	order := make([]string, 0, len(ids))
	var visit func(string) error
	visit = func(id string) error {
		switch state[id] {
		case 1:
			return fmt.Errorf("%w: encountered cycle while ordering %s", ErrDependencyCycle, id)
		case 2:
			return nil
		}
		state[id] = 1
		dependencies := make([]string, 0, len(lock.Modules[id].Dependencies))
		for dependency := range lock.Modules[id].Dependencies {
			dependencies = append(dependencies, dependency)
		}
		sort.Strings(dependencies)
		for _, dependency := range dependencies {
			if err := visit(dependency); err != nil {
				return err
			}
		}
		state[id] = 2
		order = append(order, id)
		return nil
	}
	for _, id := range ids {
		if err := visit(id); err != nil {
			return nil, err
		}
	}
	return order, nil
}
