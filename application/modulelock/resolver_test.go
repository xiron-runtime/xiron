package modulelock

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

type candidateCatalog map[string][]Candidate

func (c candidateCatalog) Candidates(_ context.Context, id string) ([]Candidate, error) {
	candidates, ok := c[id]
	if !ok {
		return nil, fmt.Errorf("Module %s not found", id)
	}
	return candidates, nil
}

func candidate(version, requested, identity string, dependencies map[string]string) Candidate {
	module := sampleModule(version, requested)
	module.Source.Identity = identity
	module.Dependencies = dependencies
	return Candidate{Module: module}
}

func TestResolverSelectsHighestCompatibleTransitiveGraph(t *testing.T) {
	catalog := candidateCatalog{
		"@acme/app": {candidate("1.0.0", "1.0.0", "acme/app", map[string]string{"@acme/lib": "^1.0.0"})},
		"@acme/lib": {
			candidate("1.1.0", "^1.0.0", "acme/lib", map[string]string{}),
			candidate("1.8.0", "^1.0.0", "acme/lib", map[string]string{}),
			{Module: sampleModule("1.9.0", "^1.0.0"), Yanked: true},
		},
	}
	lock, err := (&Resolver{Provider: catalog}).Resolve(context.Background(), map[string]Requirement{
		"@acme/app": {Version: "1.0.0"},
	}, &Project{Name: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if got := lock.Modules["@acme/lib"].Version; got != "1.8.0" {
		t.Fatalf("selected lib version = %s, want 1.8.0", got)
	}
	if lock.Project == nil || lock.Project.Name != "test" {
		t.Fatal("project identity was not retained")
	}
}

func TestResolverBacktracksForTransitiveConstraintConflict(t *testing.T) {
	catalog := candidateCatalog{
		"@acme/app": {candidate("1.0.0", "1.0.0", "acme/app", map[string]string{
			"@acme/lib": "^1.0.0", "@acme/plugin": "^1.0.0",
		})},
		"@acme/lib": {
			candidate("1.8.0", "^1.0.0", "acme/lib", map[string]string{"@acme/shared": "^2.0.0"}),
			candidate("1.2.0", "^1.0.0", "acme/lib", map[string]string{"@acme/shared": "^1.0.0"}),
		},
		"@acme/plugin": {candidate("1.0.0", "^1.0.0", "acme/plugin", map[string]string{"@acme/shared": "^1.0.0"})},
		"@acme/shared": {
			candidate("2.0.0", "^1.0.0 || ^2.0.0", "acme/shared", map[string]string{}),
			candidate("1.5.0", "^1.0.0 || ^2.0.0", "acme/shared", map[string]string{}),
		},
	}
	lock, err := (&Resolver{Provider: catalog}).Resolve(context.Background(), map[string]Requirement{
		"@acme/app": {Version: "1.0.0"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := lock.Modules["@acme/lib"].Version; got != "1.2.0" {
		t.Fatalf("lib version = %s, want backtracked 1.2.0", got)
	}
	if got := lock.Modules["@acme/shared"].Version; got != "1.5.0" {
		t.Fatalf("shared version = %s, want 1.5.0", got)
	}
}

func TestResolverRejectsConflictingImmutableReleaseDigests(t *testing.T) {
	first := candidate("1.0.0", "^1.0.0", "mirror-a", map[string]string{})
	second := candidate("1.0.0", "^1.0.0", "mirror-b", map[string]string{})
	second.Module.Archive.SHA256 = digestB
	catalog := candidateCatalog{"@acme/app": {first, second}}
	_, err := (&Resolver{Provider: catalog}).Resolve(context.Background(), map[string]Requirement{
		"@acme/app": {Version: "^1.0.0"},
	}, nil)
	if !errors.Is(err, ErrIntegrityConflict) {
		t.Fatalf("Resolve error = %v, want integrity conflict", err)
	}
}

func TestResolverRequiresExplicitConstraintAndHonorsSourceOverride(t *testing.T) {
	catalog := candidateCatalog{
		"@acme/app": {
			candidate("1.0.0", "^1.0.0", "mirror-a", map[string]string{}),
			candidate("1.1.0", "^1.0.0", "mirror-b", map[string]string{}),
		},
	}
	resolver := &Resolver{Provider: catalog}
	if _, err := resolver.Resolve(context.Background(), map[string]Requirement{"@acme/app": {}}, nil); !errors.Is(err, ErrNoCandidate) {
		t.Fatalf("empty constraint error = %v", err)
	}
	lock, err := resolver.Resolve(context.Background(), map[string]Requirement{
		"@acme/app": {Version: "^1.0.0", SourceIdentity: "mirror-a"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := lock.Modules["@acme/app"].Version; got != "1.0.0" {
		t.Fatalf("selected version = %s, want source-pinned 1.0.0", got)
	}
}

func TestResolverRejectsTransitiveCycle(t *testing.T) {
	catalog := candidateCatalog{
		"@acme/a": {candidate("1.0.0", "1.0.0", "a", map[string]string{"@acme/b": "1.0.0"})},
		"@acme/b": {candidate("1.0.0", "1.0.0", "b", map[string]string{"@acme/a": "1.0.0"})},
	}
	_, err := (&Resolver{Provider: catalog}).Resolve(context.Background(), map[string]Requirement{
		"@acme/a": {Version: "1.0.0"},
	}, nil)
	if !errors.Is(err, ErrDependencyCycle) {
		t.Fatalf("Resolve error = %v, want dependency cycle", err)
	}
}

func TestResolverExcludesImplicitPrereleasesAndAllowsExplicitPrerelease(t *testing.T) {
	catalog := candidateCatalog{
		"@acme/app": {
			candidate("1.0.0", "^1.0.0", "stable", map[string]string{}),
			candidate("1.1.0-rc.1", ">=1.0.0-0", "preview", map[string]string{}),
		},
	}
	resolver := &Resolver{Provider: catalog}
	lock, err := resolver.Resolve(context.Background(), map[string]Requirement{
		"@acme/app": {Version: "^1.0.0"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := lock.Modules["@acme/app"].Version; got != "1.0.0" {
		t.Fatalf("implicit prerelease selection = %s, want stable 1.0.0", got)
	}
	lock, err = resolver.Resolve(context.Background(), map[string]Requirement{
		"@acme/app": {Version: "1.1.0-rc.1"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := lock.Modules["@acme/app"].Version; got != "1.1.0-rc.1" {
		t.Fatalf("explicit prerelease selection = %s, want 1.1.0-rc.1", got)
	}
}

func TestResolverTreatsAnyNonYankedMirrorAsAvailable(t *testing.T) {
	yanked := candidate("1.0.0", "^1.0.0", "mirror-a", map[string]string{})
	yanked.Yanked = true
	available := candidate("1.0.0", "^1.0.0", "mirror-b", map[string]string{})
	catalog := candidateCatalog{"@acme/app": {yanked, available}}
	lock, err := (&Resolver{Provider: catalog}).Resolve(context.Background(), map[string]Requirement{
		"@acme/app": {Version: "^1.0.0"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := lock.Modules["@acme/app"].Source.Identity; got != "mirror-b" {
		t.Fatalf("selected source identity = %q, want non-yanked mirror-b", got)
	}
}

func TestResolverUsesSourcePriorityAndPreservesExplicitOverride(t *testing.T) {
	lowPriority := candidate("1.0.0", "^1.0.0", "mirror-z", map[string]string{})
	lowPriority.Priority = 10
	preferred := candidate("1.0.0", "^1.0.0", "mirror-a", map[string]string{})
	preferred.Priority = 1
	catalog := candidateCatalog{"@acme/app": {lowPriority, preferred}}
	resolver := &Resolver{Provider: catalog}

	lock, err := resolver.Resolve(context.Background(), map[string]Requirement{
		"@acme/app": {Version: "^1.0.0"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := lock.Modules["@acme/app"].Source.Identity; got != "mirror-a" {
		t.Fatalf("selected source = %q, want highest-priority mirror-a", got)
	}

	lock, err = resolver.Resolve(context.Background(), map[string]Requirement{
		"@acme/app": {Version: "^1.0.0", SourceIdentity: "mirror-z"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := lock.Modules["@acme/app"].Source.Identity; got != "mirror-z" {
		t.Fatalf("source override selected %q, want mirror-z", got)
	}
}

func TestResolverBoundsProviderCandidateSets(t *testing.T) {
	candidates := make([]Candidate, maxResolverCandidates+1)
	for i := range candidates {
		candidates[i] = candidate("1.0.0", "1.0.0", "mirror", map[string]string{})
	}
	_, err := (&Resolver{Provider: candidateCatalog{"@acme/app": candidates}}).Resolve(
		context.Background(),
		map[string]Requirement{"@acme/app": {Version: "1.0.0"}},
		nil,
	)
	if !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Resolve error = %v, want ErrResolutionLimit", err)
	}
}

func TestResolverBoundsRootAndDependencyGraphSizes(t *testing.T) {
	roots := make(map[string]Requirement, maxResolverModules+1)
	for i := 0; i <= maxResolverModules; i++ {
		id := fmt.Sprintf("@acme/module-%04d", i)
		roots[id] = Requirement{Version: "1.0.0"}
	}
	_, err := (&Resolver{Provider: candidateCatalog{}}).Resolve(context.Background(), roots, nil)
	if !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("oversized root graph error = %v, want ErrResolutionLimit", err)
	}
}

func TestResolverBoundsCandidateDependencyFanout(t *testing.T) {
	dependencies := make(map[string]string, maxResolverDependencies+1)
	for i := 0; i <= maxResolverDependencies; i++ {
		dependencies[fmt.Sprintf("@acme/dependency-%04d", i)] = "1.0.0"
	}
	_, err := (&Resolver{Provider: candidateCatalog{
		"@acme/app": {candidate("1.0.0", "1.0.0", "mirror", dependencies)},
	}}).Resolve(
		context.Background(),
		map[string]Requirement{"@acme/app": {Version: "1.0.0"}},
		nil,
	)
	if !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Resolve error = %v, want ErrResolutionLimit", err)
	}
}

func TestResolverBoundsAggregateRequirements(t *testing.T) {
	const parents = 65
	const fanout = 1024
	catalog := candidateCatalog{}
	roots := make(map[string]Requirement, parents)
	for i := 0; i < parents; i++ {
		parentID := fmt.Sprintf("@acme/parent-%02d", i)
		roots[parentID] = Requirement{Version: "1.0.0"}
		dependencies := make(map[string]string, fanout)
		for j := 0; j < fanout; j++ {
			dependencies[fmt.Sprintf("@acme/shared-%04d", j)] = "1.0.0"
		}
		catalog[parentID] = []Candidate{candidate("1.0.0", "1.0.0", parentID, dependencies)}
	}
	for j := 0; j < fanout; j++ {
		id := fmt.Sprintf("@acme/shared-%04d", j)
		catalog[id] = []Candidate{candidate("1.0.0", "1.0.0", id, map[string]string{})}
	}
	_, err := (&Resolver{Provider: catalog}).Resolve(context.Background(), roots, nil)
	if !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Resolve error = %v, want ErrResolutionLimit", err)
	}
}

func TestResolverBoundsAggregateCandidateSetsAcrossModules(t *testing.T) {
	catalog := candidateCatalog{
		"@acme/a": {candidate("1.0.0", "1.0.0", "a", map[string]string{})},
		"@acme/b": {candidate("1.0.0", "1.0.0", "b", map[string]string{})},
	}
	_, err := (&Resolver{Provider: catalog}).resolveWithBudgets(context.Background(), map[string]Requirement{
		"@acme/a": {Version: "1.0.0"},
		"@acme/b": {Version: "1.0.0"},
	}, nil, maxResolverArchiveBytes, 1)
	if !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Resolve error = %v, want ErrResolutionLimit for aggregate candidate budget", err)
	}
}

func TestResolverBoundsAggregateCandidateMetadata(t *testing.T) {
	catalog := candidateCatalog{
		"@acme/a":   {candidate("1.0.0", "1.0.0", "a", map[string]string{"@acme/dep": "1.0.0"})},
		"@acme/dep": {candidate("1.0.0", "1.0.0", "dep", map[string]string{})},
	}
	_, err := (&Resolver{Provider: catalog}).resolveWithResourceBudgets(context.Background(), map[string]Requirement{
		"@acme/a": {Version: "1.0.0"},
	}, nil, maxResolverArchiveBytes, maxResolverTotalCandidates, 64)
	if !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Resolve error = %v, want ErrResolutionLimit for aggregate metadata budget", err)
	}
}
func TestResolverBoundsAggregateRootRequirementMetadata(t *testing.T) {
	constraint := strings.Repeat("1", int(maxResolverRootRequirementBytes))
	_, err := (&Resolver{Provider: candidateCatalog{}}).Resolve(context.Background(), map[string]Requirement{
		"@acme/app": {Version: constraint},
	}, nil)
	if !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Resolve error = %v, want ErrResolutionLimit for root metadata budget", err)
	}
}
func TestResolverRejectsMissingCandidateBudgetWithoutPanicking(t *testing.T) {
	resolver := &Resolver{Provider: candidateCatalog{
		"@acme/app": {candidate("1.0.0", "1.0.0", "mirror", map[string]string{})},
	}}
	searchBudget := maxResolverSearchStates
	_, err := resolver.search(context.Background(), map[string][]Requirement{
		"@acme/app": {{Version: "1.0.0"}},
	}, map[string]Candidate{}, map[string][]Candidate{}, &searchBudget, 1)
	if !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("search error = %v, want ErrResolutionLimit when candidate budget is missing", err)
	}
}
