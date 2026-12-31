package modulelock

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
)

// ErrRegistryNotFound indicates that a configured source has no release for
// the requested Module. It is the only source error that RegistrySet ignores.
var ErrRegistryNotFound = errors.New("Module not found in registry")

const (
	maxRegistrySources                      = 64
	maxRegistryCandidateMetadataBytes int64 = 16 << 20
)

// CandidateSource is one configured Module registry. Name must be stable and
// unique within a RegistrySet; candidates must contain immutable release data.
type CandidateSource interface {
	Name() string
	Candidates(ctx context.Context, id string) ([]Candidate, error)
}

// RegistrySet aggregates configured sources in their declared priority order.
// A failure from any source other than ErrRegistryNotFound aborts resolution:
// silently skipping an unavailable higher-priority source could change the
// selected release and make the result dependent on transient network state.
type registryEntry struct {
	name   string
	source CandidateSource
}

type RegistrySet struct {
	mu      sync.RWMutex
	sources []registryEntry
	names   map[string]struct{}
}

// NewRegistrySet creates an ordered registry aggregator.
func NewRegistrySet(sources ...CandidateSource) (*RegistrySet, error) {
	set := &RegistrySet{names: make(map[string]struct{})}
	for _, source := range sources {
		if err := set.Add(source); err != nil {
			return nil, err
		}
	}
	return set, nil
}

// Add appends source at the next priority. Duplicate or blank names are
// rejected so source order and lock provenance remain unambiguous.
func (r *RegistrySet) Add(source CandidateSource) error {
	if r == nil {
		return errors.New("Module registry set is nil")
	}
	if source == nil {
		return errors.New("Module registry source is nil")
	}
	name := strings.TrimSpace(source.Name())
	if name == "" {
		return errors.New("Module registry source name is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.names == nil {
		r.names = make(map[string]struct{})
	}
	if _, exists := r.names[name]; exists {
		return fmt.Errorf("Module registry source %q is already configured", name)
	}
	if len(r.sources) >= maxRegistrySources {
		return fmt.Errorf("%w: configured registry count exceeds %d", ErrResolutionLimit, maxRegistrySources)
	}
	r.names[name] = struct{}{}
	r.sources = append(r.sources, registryEntry{name: name, source: source})
	return nil
}

// Names returns source names in configured priority order.
func (r *RegistrySet) Names() []string {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, len(r.sources))
	for i, source := range r.sources {
		names[i] = source.name
	}
	return names
}

// Candidates merges releases from all configured sources. Not-found responses
// are ordinary misses; transport, authentication, and integrity errors fail
// closed. The configured source position becomes the resolver priority.
func (r *RegistrySet) Candidates(ctx context.Context, id string) ([]Candidate, error) {
	if ctx == nil {
		return nil, errors.New("Module registry query context is nil")
	}
	if err := ValidateID(id); err != nil {
		return nil, fmt.Errorf("invalid Module registry query ID: %w", err)
	}
	if r == nil {
		return nil, fmt.Errorf("%w: no Module registries configured", ErrRegistryNotFound)
	}
	r.mu.RLock()
	sources := append([]registryEntry(nil), r.sources...)
	r.mu.RUnlock()
	if len(sources) == 0 {
		return nil, fmt.Errorf("%w: no Module registries configured", ErrRegistryNotFound)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var candidates []Candidate
	var metadataBytes int64
	for priority, entry := range sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		found, err := entry.source.Candidates(ctx, id)
		if err != nil {
			if errors.Is(err, ErrRegistryNotFound) {
				continue
			}
			return nil, fmt.Errorf("query Module registry %s for %s: %w", entry.name, id, err)
		}
		if len(found) > maxResolverCandidates-len(candidates) {
			return nil, fmt.Errorf("%w: registry aggregation exceeds %d candidates for %s", ErrResolutionLimit, maxResolverCandidates, id)
		}
		remainingMetadata := maxRegistryCandidateMetadataBytes - metadataBytes
		foundMetadata := candidateMetadataSize(found, remainingMetadata)
		if foundMetadata > remainingMetadata {
			return nil, fmt.Errorf("%w: registry candidate metadata exceeds %d bytes for %s", ErrResolutionLimit, maxRegistryCandidateMetadataBytes, id)
		}
		metadataBytes += foundMetadata
		for _, candidate := range found {
			candidate.Priority = priority
			candidate.Module.Registry = entry.name
			candidates = append(candidates, candidate)
		}
	}
	if len(candidates) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrRegistryNotFound, id)
	}
	return candidates, nil
}
