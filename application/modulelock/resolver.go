package modulelock

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/Masterminds/semver/v3"
)

var (
	ErrNoCandidate     = errors.New("no Module version satisfies all constraints")
	ErrResolutionLimit = errors.New("Module resolution resource limit exceeded")
)

const (
	maxResolverModules                      = maxLockModules
	maxResolverCandidates                   = 1024
	maxResolverTotalCandidates              = 16384
	maxResolverCandidateMetadataBytes int64 = 64 << 20
	maxResolverRootRequirementBytes   int64 = 4 << 20
	maxResolverDependencies                 = 1024
	maxResolverSearchStates                 = 100000
	maxResolverRequirements                 = maxLockDependencyEdges
	maxResolverArchiveBytes           int64 = 1 << 30
)

type resolverCandidateBudgetKey struct{}

type resolverCandidateBudget struct {
	remaining         int
	limit             int
	metadataRemaining int64
	metadataLimit     int64
}

func newResolverCandidateBudget(candidateLimit int, metadataLimit int64) *resolverCandidateBudget {
	return &resolverCandidateBudget{remaining: candidateLimit, limit: candidateLimit, metadataRemaining: metadataLimit, metadataLimit: metadataLimit}
}

func (b *resolverCandidateBudget) consume(count int) bool {
	if b == nil || count < 0 || count > b.remaining {
		return false
	}
	b.remaining -= count
	return true
}

func (b *resolverCandidateBudget) consumeMetadata(bytes int64) bool {
	if b == nil || bytes < 0 || bytes > b.metadataRemaining {
		return false
	}
	b.metadataRemaining -= bytes
	return true
}

func candidateMetadataSize(candidates []Candidate, limit int64) int64 {
	var total int64
	add := func(value string) {
		if total > limit-int64(len(value)) {
			total = limit + 1
			return
		}
		total += int64(len(value))
	}
	entry := func() {
		if total > limit-32 {
			total = limit + 1
			return
		}
		total += 32
	}
	for _, candidate := range candidates {
		module := candidate.Module
		add(module.Requested)
		add(module.Version)
		add(module.Source.Type)
		add(module.Source.Identity)
		add(module.Source.Repository)
		add(module.Source.Release)
		add(module.Source.Asset)
		add(module.Registry)
		add(module.Archive.SHA256)
		add(module.Manifest.SHA256)
		if total > limit {
			return total
		}
		for id, constraint := range module.Dependencies {
			entry()
			add(id)
			add(constraint)
			if total > limit {
				return total
			}
		}
		for id, executor := range module.Executors {
			entry()
			add(id)
			add(executor.Protocol)
			add(executor.Runtime)
			if total > limit {
				return total
			}
			for target, digest := range executor.Artifacts {
				entry()
				add(target)
				add(digest)
				if total > limit {
					return total
				}
			}
		}
	}
	return total
}

// CandidateProvider interface for candidate source aggregation.
type CandidateProvider interface {
	Candidates(ctx context.Context, id string) ([]Candidate, error)
}

// Candidate is one immutable Registry/local release. Yanked releases are
// excluded from ordinary dependency selection.
type Candidate struct {
	Module Module
	Yanked bool
	// Priority follows configured source order; lower values are preferred.
	Priority int
}

// Requirement is a user or transitive dependency constraint. SourceIdentity,
// when set by an explicit source override, restricts candidate selection.
type Requirement struct {
	Version        string
	SourceIdentity string
}

// Resolver selects a deterministic, constraint-consistent transitive graph.
// It backtracks when a newer candidate introduces incompatible transitive
// requirements, rather than producing a partially valid lock.
type Resolver struct {
	Provider CandidateProvider
}

// Resolve computes a complete lock from explicit root requirements. Empty
// constraints are rejected: Registry imports must never imply latest.
func (r *Resolver) Resolve(ctx context.Context, roots map[string]Requirement, project *Project) (Lock, error) {
	return r.resolveWithArchiveBudget(ctx, roots, project, maxResolverArchiveBytes)
}

func (r *Resolver) resolveWithArchiveBudget(ctx context.Context, roots map[string]Requirement, project *Project, archiveLimit int64) (Lock, error) {
	return r.resolveWithBudgets(ctx, roots, project, archiveLimit, maxResolverTotalCandidates)
}

func (r *Resolver) resolveWithBudgets(ctx context.Context, roots map[string]Requirement, project *Project, archiveLimit int64, candidateLimit int) (Lock, error) {
	return r.resolveWithResourceBudgets(ctx, roots, project, archiveLimit, candidateLimit, maxResolverCandidateMetadataBytes)
}

func (r *Resolver) resolveWithResourceBudgets(ctx context.Context, roots map[string]Requirement, project *Project, archiveLimit int64, candidateLimit int, metadataLimit int64) (Lock, error) {
	if ctx == nil {
		return Lock{}, errors.New("Module resolution context is nil")
	}
	if r == nil || r.Provider == nil {
		return Lock{}, errors.New("Module candidate provider is required")
	}
	if len(roots) == 0 {
		return Lock{}, errors.New("at least one explicit Module requirement is required")
	}
	if len(roots) > maxResolverModules {
		return Lock{}, fmt.Errorf("%w: root Module count %d exceeds %d", ErrResolutionLimit, len(roots), maxResolverModules)
	}
	if archiveLimit <= 0 || candidateLimit <= 0 || metadataLimit <= 0 {
		return Lock{}, fmt.Errorf("%w: archive verification budget must be positive", ErrResolutionLimit)
	}
	ctx = context.WithValue(ctx, localArchiveBudgetKey{}, newLocalArchiveBudget(archiveLimit))
	ctx = context.WithValue(ctx, localManifestBudgetKey{}, newLocalManifestBudget(maxLocalRegistryManifestBytes))
	ctx = context.WithValue(ctx, resolverCandidateBudgetKey{}, newResolverCandidateBudget(candidateLimit, metadataLimit))
	constraints := make(map[string][]Requirement, len(roots))
	ids := make([]string, 0, len(roots))
	var rootRequirementBytes int64
	for id, requirement := range roots {
		if err := ValidateID(id); err != nil {
			return Lock{}, fmt.Errorf("root requirement: %w", err)
		}
		requirement.Version = strings.TrimSpace(requirement.Version)
		rootRequirementBytes += int64(len(id)) + int64(len(requirement.Version)) + int64(len(requirement.SourceIdentity)) + 32
		if rootRequirementBytes > maxResolverRootRequirementBytes {
			return Lock{}, fmt.Errorf("%w: root requirement metadata exceeds %d bytes", ErrResolutionLimit, maxResolverRootRequirementBytes)
		}
		if requirement.Version == "" {
			return Lock{}, fmt.Errorf("%w: %s has no explicit version constraint", ErrNoCandidate, id)
		}
		if _, err := semver.NewConstraint(requirement.Version); err != nil {
			return Lock{}, fmt.Errorf("Module %s has invalid constraint %q: %w", id, requirement.Version, err)
		}
		if strings.ContainsAny(requirement.SourceIdentity, "\r\n\x00") {
			return Lock{}, fmt.Errorf("Module %s has invalid source override", id)
		}
		constraints[id] = []Requirement{requirement}
		ids = append(ids, id)
	}
	sort.Strings(ids)

	cache := make(map[string][]Candidate)
	budget := maxResolverSearchStates
	resolved, err := r.search(ctx, constraints, map[string]Candidate{}, cache, &budget, requirementCount(constraints))
	if err != nil {
		return Lock{}, err
	}
	lock := New()
	lock.Project = project
	resolvedConstraints := collectResolvedRequirements(roots, resolved)
	for id, candidate := range resolved {
		module := candidate.Module
		module.Requested = combineConstraints(resolvedConstraints[id])
		lock.Modules[id] = module
	}
	if err := lock.Validate(); err != nil {
		return Lock{}, fmt.Errorf("resolved Module graph is invalid: %w", err)
	}
	return lock, nil
}

func collectResolvedRequirements(roots map[string]Requirement, selected map[string]Candidate) map[string][]Requirement {
	constraints := make(map[string][]Requirement, len(selected))
	pending := make([]string, 0, len(roots))
	for id, requirement := range roots {
		constraints[id] = append(constraints[id], requirement)
		pending = append(pending, id)
	}
	sort.Strings(pending)
	visited := make(map[string]bool, len(selected))
	for len(pending) > 0 {
		id := pending[0]
		pending = pending[1:]
		if visited[id] {
			continue
		}
		visited[id] = true
		candidate, ok := selected[id]
		if !ok {
			continue
		}
		dependencies := make([]string, 0, len(candidate.Module.Dependencies))
		for dependency := range candidate.Module.Dependencies {
			dependencies = append(dependencies, dependency)
		}
		sort.Strings(dependencies)
		for _, dependency := range dependencies {
			constraints[dependency] = append(constraints[dependency], Requirement{Version: candidate.Module.Dependencies[dependency]})
			pending = append(pending, dependency)
		}
	}
	return constraints
}

func (r *Resolver) search(
	ctx context.Context,
	constraints map[string][]Requirement,
	selected map[string]Candidate,
	cache map[string][]Candidate,
	budget *int,
	requirements int,
) (map[string]Candidate, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if budget == nil || *budget <= 0 {
		return nil, fmt.Errorf("%w: search state limit %d reached", ErrResolutionLimit, maxResolverSearchStates)
	}
	*budget = *budget - 1
	if len(constraints) > maxResolverModules {
		return nil, fmt.Errorf("%w: dependency graph exceeds %d Modules", ErrResolutionLimit, maxResolverModules)
	}
	for id, candidate := range selected {
		if !matchesRequirements(candidate, constraints[id]) {
			return nil, fmt.Errorf("%w: selected %s@%s no longer satisfies accumulated constraints", ErrNoCandidate, id, candidate.Module.Version)
		}
	}
	var nextID string
	for id := range constraints {
		if _, ok := selected[id]; !ok && (nextID == "" || id < nextID) {
			nextID = id
		}
	}
	if nextID == "" {
		if hasCandidateCycle(selected) {
			return nil, ErrDependencyCycle
		}
		return selected, nil
	}

	candidates, ok := cache[nextID]
	if !ok {
		var err error
		candidates, err = r.Provider.Candidates(ctx, nextID)
		if err != nil {
			return nil, fmt.Errorf("list candidates for %s: %w", nextID, err)
		}
		if len(candidates) > maxResolverCandidates {
			return nil, fmt.Errorf("%w: %s has %d candidates; maximum is %d", ErrResolutionLimit, nextID, len(candidates), maxResolverCandidates)
		}
		candidateBudget, ok := ctx.Value(resolverCandidateBudgetKey{}).(*resolverCandidateBudget)
		if !ok || candidateBudget == nil {
			return nil, fmt.Errorf("%w: aggregate candidate budget is unavailable", ErrResolutionLimit)
		}
		if !candidateBudget.consume(len(candidates)) {
			return nil, fmt.Errorf("%w: aggregate candidate count exceeds %d", ErrResolutionLimit, candidateBudget.limit)
		}
		metadataBytes := candidateMetadataSize(candidates, candidateBudget.metadataLimit)
		if !candidateBudget.consumeMetadata(metadataBytes) {
			return nil, fmt.Errorf("%w: aggregate candidate metadata exceeds %d bytes", ErrResolutionLimit, candidateBudget.metadataLimit)
		}
		candidates, err = normalizeCandidates(nextID, candidates)
		if err != nil {
			return nil, err
		}
		cache[nextID] = candidates
	}

	matching := make([]Candidate, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate.Yanked || !matchesRequirements(candidate, constraints[nextID]) {
			continue
		}
		matching = append(matching, candidate)
	}
	if len(matching) == 0 {
		return nil, fmt.Errorf("%w: %s requires %s", ErrNoCandidate, nextID, combineConstraints(constraints[nextID]))
	}

	var lastErr error
	for _, candidate := range matching {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(candidate.Module.Dependencies) > maxResolverDependencies {
			lastErr = fmt.Errorf("%w: %s@%s declares %d dependencies; maximum is %d", ErrResolutionLimit, nextID, candidate.Module.Version, len(candidate.Module.Dependencies), maxResolverDependencies)
			continue
		}
		// Check the aggregate edge budget before cloning constraint maps or
		// appending dependency requirements. This prevents an oversized graph
		// from allocating its full expanded representation before rejection.
		if requirements > maxResolverRequirements || len(candidate.Module.Dependencies) > maxResolverRequirements-requirements {
			lastErr = fmt.Errorf("%w: dependency requirement count exceeds %d", ErrResolutionLimit, maxResolverRequirements)
			continue
		}
		nextSelected := cloneSelected(selected)
		nextSelected[nextID] = candidate
		nextConstraints := cloneConstraints(constraints)
		for dependency, constraint := range candidate.Module.Dependencies {
			nextConstraints[dependency] = append(nextConstraints[dependency], Requirement{Version: constraint})
		}
		if hasCandidateCycle(nextSelected) {
			lastErr = ErrDependencyCycle
			continue
		}
		resolved, err := r.search(ctx, nextConstraints, nextSelected, cache, budget, requirements+len(candidate.Module.Dependencies))
		if err == nil {
			return resolved, nil
		}
		if errors.Is(err, ErrIntegrityConflict) {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		lastErr = err
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, fmt.Errorf("%w: %s", ErrNoCandidate, nextID)
}

func requirementCount(constraints map[string][]Requirement) int {
	count := 0
	for _, requirements := range constraints {
		count += len(requirements)
	}
	return count
}

func normalizeCandidates(id string, candidates []Candidate) ([]Candidate, error) {
	byVersion := make(map[string]Module, len(candidates))
	result := make([]Candidate, 0, len(candidates))
	for _, candidate := range candidates {
		module := candidate.Module
		if err := ValidateID(id); err != nil {
			return nil, err
		}
		version, err := semver.StrictNewVersion(module.Version)
		if err != nil || version.String() != module.Version {
			return nil, fmt.Errorf("%w: registry returned invalid version %q for %s", ErrInvalidLock, module.Version, id)
		}
		if (module.Source.Type != "github" && module.Source.Type != "local" && module.Source.Type != "oci" && module.Source.Type != "custom") ||
			strings.TrimSpace(module.Source.Identity) == "" ||
			strings.ContainsAny(module.Source.Identity, "\r\n\x00") ||
			!validDigest(module.Archive.SHA256) || !validDigest(module.Manifest.SHA256) ||
			module.Dependencies == nil || module.Executors == nil || len(module.Executors) == 0 {
			return nil, fmt.Errorf("%w: incomplete candidate metadata for %s@%s", ErrInvalidLock, id, module.Version)
		}
		if len(module.Dependencies) > maxResolverDependencies {
			return nil, fmt.Errorf("%w: %s@%s declares %d dependencies; maximum is %d", ErrResolutionLimit, id, module.Version, len(module.Dependencies), maxResolverDependencies)
		}
		for dependency, constraint := range module.Dependencies {
			if err := ValidateID(dependency); err != nil {
				return nil, fmt.Errorf("%w: %s dependency: %v", ErrInvalidLock, id, err)
			}
			if _, err := semver.NewConstraint(constraint); err != nil {
				return nil, fmt.Errorf("%w: %s dependency %s has invalid constraint %q", ErrInvalidLock, id, dependency, constraint)
			}
		}
		for executorID, executor := range module.Executors {
			if !executorIDPattern.MatchString(executorID) ||
				executor.Protocol != "xiron/executor/v1" ||
				(executor.Runtime != "process" && executor.Runtime != "wasm") ||
				len(executor.Artifacts) == 0 {
				return nil, fmt.Errorf("%w: invalid Executor metadata for %s@%s (%s)", ErrInvalidLock, id, module.Version, executorID)
			}
			for target, digest := range executor.Artifacts {
				if !targetPattern.MatchString(target) || !validDigest(digest) {
					return nil, fmt.Errorf("%w: invalid Executor target %q for %s@%s", ErrInvalidLock, target, id, module.Version)
				}
			}
		}
		if previous, ok := byVersion[module.Version]; ok {
			if previous.Archive.SHA256 != module.Archive.SHA256 ||
				previous.Manifest.SHA256 != module.Manifest.SHA256 {
				return nil, fmt.Errorf("%w: %s@%s", ErrIntegrityConflict, id, module.Version)
			}
			if !reflect.DeepEqual(previous.Dependencies, module.Dependencies) ||
				!reflect.DeepEqual(previous.Executors, module.Executors) {
				return nil, fmt.Errorf("%w: inconsistent immutable metadata for %s@%s", ErrIntegrityConflict, id, module.Version)
			}
		} else {
			byVersion[module.Version] = module
		}
		result = append(result, candidate)
	}
	sort.Slice(result, func(i, j int) bool {
		left, _ := semver.StrictNewVersion(result[i].Module.Version)
		right, _ := semver.StrictNewVersion(result[j].Module.Version)
		if !left.Equal(right) {
			return left.GreaterThan(right)
		}
		if result[i].Priority != result[j].Priority {
			return result[i].Priority < result[j].Priority
		}
		if result[i].Module.Source.Type != result[j].Module.Source.Type {
			return result[i].Module.Source.Type < result[j].Module.Source.Type
		}
		return result[i].Module.Source.Identity < result[j].Module.Source.Identity
	})
	return result, nil
}

func matchesRequirements(candidate Candidate, requirements []Requirement) bool {
	version, err := semver.StrictNewVersion(candidate.Module.Version)
	if err != nil {
		return false
	}
	for _, requirement := range requirements {
		constraint, err := semver.NewConstraint(requirement.Version)
		if err != nil || !constraint.Check(version) {
			return false
		}
		if requirement.SourceIdentity != "" && candidate.Module.Source.Identity != requirement.SourceIdentity {
			return false
		}
	}
	return true
}

func combineConstraints(requirements []Requirement) string {
	values := make([]string, 0, len(requirements))
	for _, requirement := range requirements {
		values = append(values, requirement.Version)
	}
	sort.Strings(values)
	return strings.Join(values, ", ")
}

func cloneSelected(source map[string]Candidate) map[string]Candidate {
	result := make(map[string]Candidate, len(source)+1)
	for id, candidate := range source {
		result[id] = candidate
	}
	return result
}

func cloneConstraints(source map[string][]Requirement) map[string][]Requirement {
	result := make(map[string][]Requirement, len(source)+1)
	for id, requirements := range source {
		result[id] = append([]Requirement(nil), requirements...)
	}
	return result
}

func hasCandidateCycle(selected map[string]Candidate) bool {
	state := make(map[string]uint8, len(selected))
	var visit func(string) bool
	visit = func(id string) bool {
		if state[id] == 1 {
			return true
		}
		if state[id] == 2 {
			return false
		}
		state[id] = 1
		for dependency := range selected[id].Module.Dependencies {
			if _, exists := selected[dependency]; exists && visit(dependency) {
				return true
			}
		}
		state[id] = 2
		return false
	}
	for id := range selected {
		if visit(id) {
			return true
		}
	}
	return false
}
