package modulelock

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

type testCandidateSource struct {
	name  string
	items []Candidate
	err   error
	calls int
}

func (s *testCandidateSource) Name() string { return s.name }
func (s *testCandidateSource) Candidates(_ context.Context, _ string) ([]Candidate, error) {
	s.calls++
	return append([]Candidate(nil), s.items...), s.err
}

func TestRegistrySetMergesCandidatesWithConfiguredPriority(t *testing.T) {
	preferred := &testCandidateSource{name: "preferred", items: []Candidate{candidate("1.0.0", "^1.0.0", "mirror-a", map[string]string{})}}
	fallback := &testCandidateSource{name: "fallback", items: []Candidate{candidate("1.1.0", "^1.0.0", "mirror-b", map[string]string{})}}
	set, err := NewRegistrySet(preferred, fallback)
	if err != nil {
		t.Fatal(err)
	}
	got, err := set.Candidates(context.Background(), "@acme/app")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Priority != 0 || got[1].Priority != 1 {
		t.Fatalf("candidate priorities = %#v", got)
	}
	if got[0].Module.Registry != "preferred" || got[1].Module.Registry != "fallback" {
		t.Fatalf("registry provenance = %q, %q", got[0].Module.Registry, got[1].Module.Registry)
	}
	if !reflect.DeepEqual(set.Names(), []string{"preferred", "fallback"}) {
		t.Fatalf("Names() = %v", set.Names())
	}
}

func TestRegistrySetIgnoresOnlyNotFoundAndFailsClosedOnSourceError(t *testing.T) {
	missing := &testCandidateSource{name: "missing", err: ErrRegistryNotFound}
	available := &testCandidateSource{name: "available", items: []Candidate{candidate("1.0.0", "1.0.0", "origin", map[string]string{})}}
	set, err := NewRegistrySet(missing, available)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := set.Candidates(context.Background(), "@acme/app"); err != nil || len(got) != 1 {
		t.Fatalf("not-found aggregation = %d candidates, %v", len(got), err)
	}

	transient := errors.New("registry unavailable")
	broken := &testCandidateSource{name: "broken", err: transient}
	set, err = NewRegistrySet(available, broken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := set.Candidates(context.Background(), "@acme/app"); !errors.Is(err, transient) {
		t.Fatalf("source failure = %v, want wrapped transient error", err)
	}
}

func TestRegistrySetRejectsDuplicateAndBlankSourceNames(t *testing.T) {
	first := &testCandidateSource{name: "local"}
	if _, err := NewRegistrySet(first, &testCandidateSource{name: "local"}); err == nil {
		t.Fatal("duplicate registry name must fail")
	}
	if _, err := NewRegistrySet(&testCandidateSource{name: "  "}); err == nil {
		t.Fatal("blank registry name must fail")
	}
}

func TestRegistrySetHonorsCancellationBetweenSources(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	first := &cancelingCandidateSource{testCandidateSource: testCandidateSource{name: "first"}, cancel: cancel}
	second := &testCandidateSource{name: "second"}
	set, err := NewRegistrySet(first, second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := set.Candidates(ctx, "@acme/app"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Candidates error = %v, want context cancellation", err)
	}
	if second.calls != 0 {
		t.Fatal("queried later source after cancellation")
	}
}

type cancelingCandidateSource struct {
	testCandidateSource
	cancel context.CancelFunc
}

func (s *cancelingCandidateSource) Candidates(ctx context.Context, id string) ([]Candidate, error) {
	s.cancel()
	return nil, ErrRegistryNotFound
}

func TestResolverUsesRegistrySetPriorityAndPersistsRegistryProvenance(t *testing.T) {
	preferred := &testCandidateSource{name: "preferred", items: []Candidate{
		candidate("1.0.0", "1.0.0", "mirror-a", map[string]string{}),
	}}
	fallback := &testCandidateSource{name: "fallback", items: []Candidate{
		candidate("1.0.0", "1.0.0", "mirror-b", map[string]string{}),
	}}
	set, err := NewRegistrySet(preferred, fallback)
	if err != nil {
		t.Fatal(err)
	}
	lock, err := (&Resolver{Provider: set}).Resolve(context.Background(), map[string]Requirement{
		"@acme/app": {Version: "1.0.0"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	module := lock.Modules["@acme/app"]
	if module.Source.Identity != "mirror-a" || module.Registry != "preferred" {
		t.Fatalf("resolved provenance = source %q registry %q, want mirror-a/preferred", module.Source.Identity, module.Registry)
	}
}

func TestRegistrySetRejectsNilContext(t *testing.T) {
	set, err := NewRegistrySet(&testCandidateSource{name: "local"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := set.Candidates(nil, "@acme/app"); err == nil {
		t.Fatal("nil context must be rejected")
	}
}

func TestRegistrySetCanAddSourcesWhileQueriesUseStableSnapshot(t *testing.T) {
	first := &testCandidateSource{name: "first", items: []Candidate{candidate("1.0.0", "1.0.0", "first", map[string]string{})}}
	second := &testCandidateSource{name: "second", items: []Candidate{candidate("1.0.0", "1.0.0", "second", map[string]string{})}}
	set, err := NewRegistrySet(first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := set.Candidates(context.Background(), "@acme/app"); err != nil {
		t.Fatal(err)
	}
	if err := set.Add(second); err != nil {
		t.Fatal(err)
	}
	got, err := set.Candidates(context.Background(), "@acme/app")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[1].Priority != 1 {
		t.Fatalf("after Add candidates = %#v", got)
	}
}

func TestRegistrySetFreezesSourceNameAndValidatesModuleID(t *testing.T) {
	source := &testCandidateSource{name: "stable", items: []Candidate{candidate("1.0.0", "1.0.0", "origin", map[string]string{})}}
	set, err := NewRegistrySet(source)
	if err != nil {
		t.Fatal(err)
	}
	source.name = "mutated"
	names := set.Names()
	if len(names) != 1 || names[0] != "stable" {
		t.Fatalf("source names = %v, want stable configured identity", names)
	}
	got, err := set.Candidates(context.Background(), "@acme/app")
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Module.Registry != "stable" {
		t.Fatalf("registry provenance = %q, want stable", got[0].Module.Registry)
	}
	if _, err := set.Candidates(context.Background(), "acme/app"); err == nil {
		t.Fatal("non-canonical Module ID must be rejected before querying sources")
	}
	if source.calls != 1 {
		t.Fatalf("source calls = %d, want only valid query", source.calls)
	}
}

func TestRegistrySetBoundsAggregateCandidateMetadata(t *testing.T) {
	oversized := candidate("1.0.0", "1.0.0", "mirror", map[string]string{})
	oversized.Module.Requested = strings.Repeat("x", int(maxRegistryCandidateMetadataBytes)+1)
	set, err := NewRegistrySet(&testCandidateSource{name: "oversized", items: []Candidate{oversized}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := set.Candidates(context.Background(), "@acme/app"); !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Candidates error = %v, want ErrResolutionLimit", err)
	}
}

func TestRegistrySetBoundsAggregateCandidates(t *testing.T) {
	items := make([]Candidate, maxResolverCandidates+1)
	for i := range items {
		items[i] = candidate("1.0.0", "1.0.0", "mirror", map[string]string{})
	}
	set, err := NewRegistrySet(&testCandidateSource{name: "oversized", items: items})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := set.Candidates(context.Background(), "@acme/app"); !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Candidates error = %v, want ErrResolutionLimit", err)
	}
}

func TestRegistrySetBoundsConfiguredSourceCount(t *testing.T) {
	set, err := NewRegistrySet()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < maxRegistrySources; i++ {
		if err := set.Add(&testCandidateSource{name: fmt.Sprintf("registry-%02d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := set.Add(&testCandidateSource{name: "overflow"}); !errors.Is(err, ErrResolutionLimit) {
		t.Fatalf("Add error = %v, want ErrResolutionLimit", err)
	}
}
