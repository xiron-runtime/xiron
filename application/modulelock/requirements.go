package modulelock

import (
	"fmt"
	"sort"

	"github.com/Masterminds/semver/v3"
)

// ValidateRequirements checks lock coverage and authored SemVer constraints
// without resolving versions or mutating the lock.
func ValidateRequirements(lock Lock, requirements map[string]string) error {
	if err := lock.Validate(); err != nil {
		return err
	}
	ids := make([]string, 0, len(requirements))
	for id := range requirements {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		module, ok := lock.Modules[id]
		if !ok {
			return fmt.Errorf("Module %s is declared by the project but missing from %s", id, FileName)
		}
		constraint, err := semver.NewConstraint(requirements[id])
		if err != nil {
			return fmt.Errorf("Module %s has invalid project constraint %q: %w", id, requirements[id], err)
		}
		version, err := semver.StrictNewVersion(module.Version)
		if err != nil {
			return fmt.Errorf("Module %s has invalid locked version %q: %w", id, module.Version, err)
		}
		if !constraint.Check(version) {
			return fmt.Errorf("Module %s locked at %s does not satisfy project constraint %q", id, module.Version, requirements[id])
		}
	}
	return nil
}
