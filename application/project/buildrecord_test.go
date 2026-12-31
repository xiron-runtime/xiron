package project

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xiron-runtime/xiron/application/internal/artifact"
	"github.com/xiron-runtime/xiron/shared/types/protocol"
	providertypes "github.com/xiron-runtime/xiron/shared/types/provider"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestSaveBuildRecordRejectsUnsafeOrMismatchedFingerprint(t *testing.T) {
	root := t.TempDir()
	for _, fingerprint := range []string{"", "../outside", "..\\outside", "nested/path", "bad:name", ".", ".."} {
		t.Run("unsafe_"+strings.ReplaceAll(fingerprint, "/", "_"), func(t *testing.T) {
			record := BuildRecord{Fingerprint: fingerprint, BuiltAt: time.Now().UTC()}
			if err := SaveBuildRecord(root, fingerprint, record); err == nil {
				t.Fatalf("SaveBuildRecord(%q) succeeded; want path validation error", fingerprint)
			}
		})
	}
	if _, err := os.Stat(filepath.Join(root, "outside", buildRecordFile)); !os.IsNotExist(err) {
		t.Fatalf("unsafe fingerprint created an outside build record: %v", err)
	}

	record := BuildRecord{Fingerprint: "record-id", BuiltAt: time.Now().UTC()}
	if err := SaveBuildRecord(root, "destination-id", record); err == nil {
		t.Fatal("SaveBuildRecord accepted a record whose fingerprint differs from its destination")
	}
	if _, err := os.Stat(BuildDir(root, "destination-id")); !os.IsNotExist(err) {
		t.Fatalf("mismatched record created a build directory: %v", err)
	}
}

func TestLoadBuildRecordRejectsFingerprintDirectoryMismatch(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(BuildDir(root, "directory-id"), 0o755); err != nil {
		t.Fatal(err)
	}
	data := []byte(`{"fingerprint":"record-id","builtAt":"2026-01-01T00:00:00Z","assemblies":[]}`)
	if err := os.WriteFile(BuildRecordPath(root, "directory-id"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	var record BuildRecord
	if err := LoadBuildRecord(root, "directory-id", &record); err == nil {
		t.Fatal("LoadBuildRecord accepted a record stored under a different fingerprint")
	}
}

func TestLoadCurrentPointerRejectsUnsafeFingerprint(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Dir(CurrentPointerPath(root)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(CurrentPointerPath(root), []byte(`{"fingerprint":"../outside"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadCurrentPointer(root); err == nil {
		t.Fatal("LoadCurrentPointer accepted a path-traversing fingerprint")
	}
}

func TestBuildRecordRoundTrip(t *testing.T) {
	root := t.TempDir()
	fingerprint := "abc123"
	rec := BuildRecord{
		Fingerprint: fingerprint,
		Assemblies: []AssemblyBuild{{
			Name: "demo",
			Key: protocol.InstanceKey{
				AssemblyID: "demo",
				Version:    "1.0.0",
				Hash:       "h1",
				Env:        "default",
			},
		}},
		BuiltAt: time.Now().UTC(),
	}

	if err := SaveBuildRecord(root, fingerprint, rec); err != nil {
		t.Fatal(err)
	}

	var got BuildRecord
	if err := LoadBuildRecord(root, fingerprint, &got); err != nil {
		t.Fatal(err)
	}
	if got.Fingerprint != rec.Fingerprint {
		t.Errorf("fingerprint = %q, want %q", got.Fingerprint, rec.Fingerprint)
	}
	if len(got.Assemblies) != 1 {
		t.Fatalf("got %d assemblies, want 1", len(got.Assemblies))
	}
	if got.Assemblies[0].Key.ColonString() != rec.Assemblies[0].Key.ColonString() {
		t.Errorf("key = %q, want %q", got.Assemblies[0].Key.ColonString(), rec.Assemblies[0].Key.ColonString())
	}
	if !got.BuiltAt.Equal(rec.BuiltAt) {
		t.Errorf("builtAt = %v, want %v", got.BuiltAt, rec.BuiltAt)
	}
}

// A frozen provider identity must survive the build record round trip so a
// later run addresses the exact provider artifact the build selected, by
// version and digest, without any host-specific path.
func TestBuildRecordRoundTripsFrozenProviders(t *testing.T) {
	root := t.TempDir()
	fingerprint := "prov123"
	rec := BuildRecord{
		Fingerprint: fingerprint,
		Assemblies: []AssemblyBuild{{
			Name: "demo",
			Key: protocol.InstanceKey{
				AssemblyID: "demo",
				Version:    "1.0.0",
				Hash:       "h1",
				Env:        "default",
			},
			Providers: []providertypes.ResolvedProvider{{
				Name:            "process",
				ResolvedVersion: "0.1.0",
				ProtocolVersion: providertypes.ProtocolVersion,
				Registry:        "bootstrap",
				Digest:          "sha256:abc",
				RuntimeKinds:    []string{"process"},
			}},
		}},
		BuiltAt: time.Now().UTC(),
	}

	if err := SaveBuildRecord(root, fingerprint, rec); err != nil {
		t.Fatal(err)
	}

	var got BuildRecord
	if err := LoadBuildRecord(root, fingerprint, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Assemblies) != 1 {
		t.Fatalf("got %d assemblies, want 1", len(got.Assemblies))
	}
	providers := got.Assemblies[0].Providers
	if len(providers) != 1 {
		t.Fatalf("frozen providers = %+v, want one entry", providers)
	}
	p := providers[0]
	if p.Name != "process" || p.ResolvedVersion != "0.1.0" || p.Digest != "sha256:abc" ||
		p.ProtocolVersion != providertypes.ProtocolVersion || p.Registry != "bootstrap" {
		t.Fatalf("frozen provider did not survive the round trip: %+v", p)
	}
}

func TestLoadBuildRecordMigratesLegacyRecord(t *testing.T) {
	root := t.TempDir()
	fingerprint := "legacy1"

	// A pre-multi-Assembly record: a single key and executor set, no
	// `assemblies` list.
	legacy := `{
  "fingerprint": "legacy1",
  "builtAt": "2026-01-01T00:00:00Z",
  "key": {"assembly_id": "demo", "version": "1.0.0", "hash": "h1", "env": "default"},
  "executors": []
}`
	writeFile(t, filepath.Join(root, xironDirectory, buildsDirectory, fingerprint, buildRecordFile), legacy)

	var got BuildRecord
	if err := LoadBuildRecord(root, fingerprint, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Assemblies) != 1 {
		t.Fatalf("migrated assemblies = %d, want 1", len(got.Assemblies))
	}
	if got.Assemblies[0].Name != "demo" {
		t.Errorf("migrated name = %q, want demo", got.Assemblies[0].Name)
	}
	if got.Assemblies[0].Key.AssemblyID != "demo" {
		t.Errorf("migrated key = %+v, want demo", got.Assemblies[0].Key)
	}
	if got.LegacyKey != nil {
		t.Errorf("legacy key was not cleared after migration")
	}
}

func TestLoadBuildRecordMissingIsErrNotBuilt(t *testing.T) {
	var rec BuildRecord
	err := LoadBuildRecord(t.TempDir(), "nonexistent", &rec)
	if !errors.Is(err, ErrNotBuilt) {
		t.Fatalf("err = %v, want ErrNotBuilt", err)
	}
}

func TestFingerprintStableAndContentSensitive(t *testing.T) {
	root := t.TempDir()
	entry := filepath.Join(root, "assembly.yaml")
	writeFile(t, entry, "assembly:\n  name: demo\n")

	a, err := ComputeFingerprint(FingerprintInputs{Entry: entry})
	if err != nil {
		t.Fatal(err)
	}
	b, err := ComputeFingerprint(FingerprintInputs{Entry: entry})
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatalf("fingerprint not stable across identical inputs: %s vs %s", a, b)
	}

	writeFile(t, entry, "assembly:\n  name: demo2\n")
	c, err := ComputeFingerprint(FingerprintInputs{Entry: entry})
	if err != nil {
		t.Fatal(err)
	}
	if c == a {
		t.Fatalf("fingerprint did not change when the entry changed")
	}
}

func TestFingerprintExcludesBuildOutputs(t *testing.T) {
	root := t.TempDir()
	execRoot := filepath.Join(root, "executors", "example", "echo", "1.0.0")
	writeFile(t, filepath.Join(execRoot, "runtime.json"), `{"metadata":{"name":"example:echo","version":"1.0.0"}}`)
	writeFile(t, filepath.Join(execRoot, "main.go"), "package main\n")
	writeFile(t, filepath.Join(execRoot, "echo"), "#!/bin/sh\n")

	elusive := filepath.Join(execRoot, "echo")
	opts := FingerprintInputs{Sources: []string{filepath.Join(root, "executors")}}
	withOutput := opts
	withOutput.Exclude = []string{elusive}

	baseIncl, err := ComputeFingerprint(opts)
	if err != nil {
		t.Fatal(err)
	}
	baseExcl, err := ComputeFingerprint(withOutput)
	if err != nil {
		t.Fatal(err)
	}
	if baseIncl == baseExcl {
		t.Fatal("sanity: excluding the binary must change the fingerprint")
	}

	// Rewriting the produced binary must churn the fingerprint when it is not
	// excluded...
	writeFile(t, elusive, "#!/bin/sh\n# changed binary bytes\n")

	afterIncl, err := ComputeFingerprint(opts)
	if err != nil {
		t.Fatal(err)
	}
	if afterIncl == baseIncl {
		t.Fatalf("build output was not captured when not excluded")
	}

	// ...but must not when it is excluded.
	afterExcl, err := ComputeFingerprint(withOutput)
	if err != nil {
		t.Fatal(err)
	}
	if afterExcl != baseExcl {
		t.Fatalf("excluded build output changed the fingerprint: %s vs %s", baseExcl, afterExcl)
	}
}

func TestFingerprintSkipsGeneratedDirs(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "capabilities", "hello.yaml"), "capability:\n  name: hello\n")
	writeFile(t, filepath.Join(root, "node_modules", "pkg", "x"), "junk\n")
	writeFile(t, filepath.Join(root, ".xiron", "manifest.json"), "junk\n")

	fp, err := ComputeFingerprint(FingerprintInputs{Sources: []string{filepath.Join(root, "capabilities")}})
	if err != nil {
		t.Fatal(err)
	}
	if fp == "" {
		t.Fatal("empty fingerprint")
	}

	// node_modules and .xiron are not part of the scanned inputs at all, so
	// mutating them must not affect a hash over capabilities/ — and adding a file
	// to node_modules directly (it was never scanned) changes nothing.
	writeFile(t, filepath.Join(root, "node_modules", "pkg", "y"), "more junk\n")
	after, err := ComputeFingerprint(FingerprintInputs{Sources: []string{filepath.Join(root, "capabilities")}})
	if err != nil {
		t.Fatal(err)
	}
	if after != fp {
		t.Fatalf("fingerprint churned on an un-scanned directory")
	}
}

func TestFingerprintMissingInputErrors(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "nope.yaml")
	_, err := ComputeFingerprint(FingerprintInputs{Entry: missing})
	if err == nil {
		t.Fatal("expected error for a declared but missing fingerprint input")
	}
}

func TestFingerprintDefaultsToImplicitRootScan(t *testing.T) {
	// An input root that does not exist must not silently produce an empty,
	// misleading fingerprint hidden behind an error.
	root := t.TempDir()
	_, err := ComputeFingerprint(FingerprintInputs{Sources: []string{filepath.Join(root, "missing")}})
	if err == nil {
		t.Fatal("expected error for a declared but missing Sources root")
	}
}

func TestBuildRecordRetainsManifestInCAS(t *testing.T) {
	root := t.TempDir()
	fingerprint := "build-retention"
	manifestPath := filepath.Join(".xiron", "assemblies", "demo", "manifest.json")
	writeFile(t, filepath.Join(root, manifestPath), `{"name":"demo","version":"1.0.0"}`)
	record := BuildRecord{
		Fingerprint: fingerprint,
		Assemblies:  []AssemblyBuild{{Name: "demo", ManifestPath: filepath.ToSlash(manifestPath)}},
	}
	if err := SaveBuildRecord(root, fingerprint, record); err != nil {
		t.Fatal(err)
	}
	var got BuildRecord
	if err := LoadBuildRecord(root, fingerprint, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Assemblies) != 1 || got.Assemblies[0].ArtifactDigest == "" {
		t.Fatalf("build manifest digest was not persisted: %+v", got.Assemblies)
	}
	cas, err := artifact.NewFileCAS(filepath.Join(root, xironDirectory, "objects", "builds"))
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := cas.Lookup(context.Background(), got.Assemblies[0].ArtifactDigest); err != nil || !found {
		t.Fatalf("manifest CAS lookup found=%v err=%v", found, err)
	}
	catalog, err := artifact.NewReferenceCatalog(filepath.Join(root, xironDirectory, "objects", "references"))
	if err != nil {
		t.Fatal(err)
	}
	refs, err := catalog.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0].Kind != artifact.ReferenceBuildArtifact || refs[0].Digest != got.Assemblies[0].ArtifactDigest {
		t.Fatalf("unexpected build artifact references: %+v", refs)
	}
}

func TestSaveBuildRecordAndSetCurrentPublishesAsOneLifecycleOperation(t *testing.T) {
	root := t.TempDir()
	manifest := filepath.Join(".xiron", "assemblies", "demo", "manifest.json")
	writeFile(t, filepath.Join(root, manifest), `{"assembly":"demo"}`)
	record := BuildRecord{
		Fingerprint: "atomic-build",
		BuiltAt:     time.Now().UTC(),
		Assemblies: []AssemblyBuild{{
			Name:         "demo",
			ManifestPath: filepath.ToSlash(manifest),
		}},
	}
	if err := SaveBuildRecordAndSetCurrent(root, record.Fingerprint, record); err != nil {
		t.Fatalf("publish build and current pointer: %v", err)
	}
	current, err := LoadCurrentPointer(root)
	if err != nil || current != record.Fingerprint {
		t.Fatalf("current pointer = %q, err=%v", current, err)
	}
	var persisted BuildRecord
	if err := LoadBuildRecord(root, current, &persisted); err != nil {
		t.Fatalf("load published build: %v", err)
	}
	if persisted.Fingerprint != record.Fingerprint || len(persisted.Assemblies) != 1 || persisted.Assemblies[0].ArtifactDigest == "" {
		t.Fatalf("published record is incomplete: %+v", persisted)
	}
	entries, err := os.ReadDir(filepath.Join(root, xironDirectory))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".current-") || strings.HasPrefix(entry.Name(), ".build-") {
			t.Fatalf("staging file leaked after publication: %s", entry.Name())
		}
	}
}

func TestPruneBuildRecordsPreservesCurrentAndRemovesOnlyObsoleteRoots(t *testing.T) {
	root := t.TempDir()
	builtAt := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i, fingerprint := range []string{"build-old", "build-middle", "build-new"} {
		manifest := filepath.Join(".xiron", "assemblies", "demo", fingerprint+".json")
		writeFile(t, filepath.Join(root, manifest), `{"fingerprint":"`+fingerprint+`"}`)
		record := BuildRecord{
			Fingerprint: fingerprint,
			BuiltAt:     builtAt.Add(time.Duration(i) * time.Hour),
			Assemblies:  []AssemblyBuild{{Name: "demo", ManifestPath: filepath.ToSlash(manifest)}},
		}
		if err := SaveBuildRecord(root, fingerprint, record); err != nil {
			t.Fatal(err)
		}
	}
	// The active build is older than the newest build and must survive even
	// when the requested retention count is one.
	if err := SaveCurrentPointer(root, "build-old"); err != nil {
		t.Fatal(err)
	}
	removed, err := PruneBuildRecords(root, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(removed) != 1 || removed[0] != "build-middle" {
		t.Fatalf("unexpected pruned builds: %v", removed)
	}
	for _, fingerprint := range []string{"build-old", "build-new"} {
		if _, err := os.Stat(BuildRecordPath(root, fingerprint)); err != nil {
			t.Fatalf("protected build %q was removed: %v", fingerprint, err)
		}
	}
	if _, err := os.Stat(BuildDir(root, "build-middle")); !os.IsNotExist(err) {
		t.Fatalf("obsolete build directory still exists, err=%v", err)
	}
	catalog, err := artifact.NewReferenceCatalog(filepath.Join(root, xironDirectory, "objects", "references"))
	if err != nil {
		t.Fatal(err)
	}
	refs, err := catalog.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 2 {
		t.Fatalf("expected references for only retained builds, got %+v", refs)
	}
	for _, ref := range refs {
		if strings.Contains(ref.Owner, "build-middle") {
			t.Fatalf("obsolete build reference remains: %+v", ref)
		}
	}
	removed, err = PruneBuildRecords(root, 1)
	if err != nil || len(removed) != 0 {
		t.Fatalf("prune should be idempotent, removed=%v err=%v", removed, err)
	}
}

func TestPruneBuildRecordsFailsClosedOnCorruptBuild(t *testing.T) {
	root := t.TempDir()
	for _, fingerprint := range []string{"valid-old", "corrupt-new"} {
		if err := os.MkdirAll(BuildDir(root, fingerprint), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	valid := BuildRecord{Fingerprint: "valid-old", BuiltAt: time.Unix(1, 0).UTC()}
	if err := SaveBuildRecord(root, valid.Fingerprint, valid); err != nil {
		t.Fatal(err)
	}
	writeFile(t, BuildRecordPath(root, "corrupt-new"), "not-json")
	if _, err := PruneBuildRecords(root, 1); err == nil {
		t.Fatal("expected corrupt build record to abort pruning")
	}
	if _, err := os.Stat(BuildRecordPath(root, "valid-old")); err != nil {
		t.Fatalf("valid build was deleted despite validation failure: %v", err)
	}
}

func TestBuildRecordRejectsManifestSymlinkEscape(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	writeFile(t, filepath.Join(outside, "manifest.json"), `{"outside":true}`)
	projectAssemblies := filepath.Join(root, ".xiron", "assemblies")
	if err := os.MkdirAll(projectAssemblies, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(projectAssemblies, "linked")); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	record := BuildRecord{
		Fingerprint: "symlink-escape",
		Assemblies: []AssemblyBuild{{
			Name:         "linked",
			ManifestPath: filepath.ToSlash(filepath.Join(".xiron", "assemblies", "linked", "manifest.json")),
		}},
	}
	if err := SaveBuildRecord(root, record.Fingerprint, record); err == nil {
		t.Fatal("expected manifest symlink traversal to be rejected")
	}
	catalog, err := artifact.NewReferenceCatalog(filepath.Join(root, ".xiron", "objects", "references"))
	if err != nil {
		t.Fatal(err)
	}
	refs, err := catalog.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 0 {
		t.Fatalf("rejected build unexpectedly published artifact roots: %+v", refs)
	}
}

func TestConcurrentBuildPublicationAndPruningAreSerialized(t *testing.T) {
	root := t.TempDir()
	const count = 12
	baseManifest := filepath.Join(".xiron", "assemblies", "demo", "base.json")
	writeFile(t, filepath.Join(root, baseManifest), `{"build":"base"}`)
	base := BuildRecord{
		Fingerprint: "base-build",
		BuiltAt:     time.Unix(1, 0).UTC(),
		Assemblies: []AssemblyBuild{{
			Name:         "demo",
			ManifestPath: filepath.ToSlash(baseManifest),
		}},
	}
	if err := SaveBuildRecord(root, base.Fingerprint, base); err != nil {
		t.Fatal(err)
	}
	if err := SaveCurrentPointer(root, base.Fingerprint); err != nil {
		t.Fatal(err)
	}

	errs := make(chan error, count*2)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		i := i
		wg.Add(2)
		go func() {
			defer wg.Done()
			fingerprint := fmt.Sprintf("build-%02d", i)
			manifest := filepath.Join(".xiron", "assemblies", "demo", fingerprint+".json")
			writeFile(t, filepath.Join(root, manifest), fmt.Sprintf(`{"build":%q}`, fingerprint))
			record := BuildRecord{
				Fingerprint: fingerprint,
				BuiltAt:     time.Unix(int64(i+2), 0).UTC(),
				Assemblies: []AssemblyBuild{{
					Name:         "demo",
					ManifestPath: filepath.ToSlash(manifest),
				}},
			}
			errs <- SaveBuildRecord(root, fingerprint, record)
		}()
		go func() {
			defer wg.Done()
			_, err := PruneBuildRecords(root, 3)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent build lifecycle operation: %v", err)
		}
	}
	current, err := LoadCurrentPointer(root)
	if err != nil || current != base.Fingerprint {
		t.Fatalf("current build = %q, err=%v; want protected %q", current, err, base.Fingerprint)
	}
	if _, err := os.Stat(BuildRecordPath(root, base.Fingerprint)); err != nil {
		t.Fatalf("current build was pruned: %v", err)
	}
	if _, err := PruneBuildRecords(root, 3); err != nil {
		t.Fatalf("final prune: %v", err)
	}
}

func TestPruneBuildRecordsReconcilesOrphanedArtifactReferences(t *testing.T) {
	root := t.TempDir()
	manifest := filepath.Join(".xiron", "assemblies", "demo", "retained.json")
	writeFile(t, filepath.Join(root, manifest), `{"retained":true}`)
	record := BuildRecord{
		Fingerprint: "retained-build",
		BuiltAt:     time.Unix(10, 0).UTC(),
		Assemblies:  []AssemblyBuild{{Name: "demo", ManifestPath: filepath.ToSlash(manifest)}},
	}
	if err := SaveBuildRecord(root, record.Fingerprint, record); err != nil {
		t.Fatal(err)
	}

	// Simulate a process crash after the obsolete build directory was removed
	// but before its reference catalog entry was deleted.
	catalog, err := artifact.NewReferenceCatalog(filepath.Join(root, xironDirectory, "objects", "references"))
	if err != nil {
		t.Fatal(err)
	}
	orphanDigest := "sha256:" + strings.Repeat("a", 64)
	orphanOwner := filepath.ToSlash(filepath.Join("project", root, "build", "interrupted-build", "demo"))
	if err := catalog.Register(context.Background(), artifact.ReferenceBuildArtifact, orphanOwner, orphanDigest); err != nil {
		t.Fatal(err)
	}

	removed, err := PruneBuildRecords(root, 1)
	if err != nil {
		t.Fatalf("reconcile interrupted prune: %v", err)
	}
	if len(removed) != 0 {
		t.Fatalf("unexpected build directories removed: %v", removed)
	}
	refs, err := catalog.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0].Owner != filepath.ToSlash(filepath.Join("project", root, "build", "retained-build", "demo")) {
		t.Fatalf("orphaned build root was not reconciled: %+v", refs)
	}
}

func TestPruneBuildRecordsReconcilesOrphanedReferencesWithoutBuildDirectory(t *testing.T) {
	root := t.TempDir()
	catalog, err := artifact.NewReferenceCatalog(filepath.Join(root, xironDirectory, "objects", "references"))
	if err != nil {
		t.Fatal(err)
	}
	digest := "sha256:" + strings.Repeat("b", 64)
	owner := filepath.ToSlash(filepath.Join("project", root, "build", "deleted-build", "demo"))
	if err := catalog.Register(context.Background(), artifact.ReferenceBuildArtifact, owner, digest); err != nil {
		t.Fatal(err)
	}
	if _, err := PruneBuildRecords(root, 1); err != nil {
		t.Fatalf("prune with no build directory: %v", err)
	}
	refs, err := catalog.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 0 {
		t.Fatalf("orphaned roots remain without a build directory: %+v", refs)
	}
}

func TestPruneBuildRecordsRequiresPositiveRetention(t *testing.T) {
	if _, err := PruneBuildRecords(t.TempDir(), 0); err == nil {
		t.Fatal("expected zero retention to be rejected")
	}
}

func TestSaveBuildRecordRollsBackNewArtifactRootsWhenPublicationFails(t *testing.T) {
	root := t.TempDir()
	fingerprint := "blocked-publication"
	manifest := filepath.Join(".xiron", "assemblies", "demo", "manifest.json")
	writeFile(t, filepath.Join(root, manifest), `{"assembly":"demo"}`)
	buildsDir := filepath.Join(root, xironDirectory, buildsDirectory)
	if err := os.MkdirAll(buildsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Force the record-directory creation to fail after the manifest has
	// already been copied into CAS and its durable reference registered.
	if err := os.WriteFile(filepath.Join(buildsDir, fingerprint), []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	record := BuildRecord{
		Fingerprint: fingerprint,
		Assemblies: []AssemblyBuild{{
			Name: "demo", ManifestPath: filepath.ToSlash(manifest),
		}},
	}
	if err := SaveBuildRecord(root, fingerprint, record); err == nil {
		t.Fatal("expected build publication to fail")
	}
	catalog, err := artifact.NewReferenceCatalog(filepath.Join(root, xironDirectory, "objects", "references"))
	if err != nil {
		t.Fatal(err)
	}
	refs, err := catalog.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 0 {
		t.Fatalf("failed publication leaked artifact roots: %+v", refs)
	}
	cas, err := artifact.NewFileCAS(filepath.Join(root, xironDirectory, "objects", "builds"))
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := cas.Inventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory) != 1 {
		t.Fatalf("expected immutable CAS object to remain for safe later reuse, got %d", len(inventory))
	}
}
