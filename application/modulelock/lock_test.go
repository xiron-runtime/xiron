package modulelock

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
)

const digestA = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const digestB = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func sampleModule(version, requested string) Module {
	return Module{
		Requested:    requested,
		Version:      version,
		Source:       Source{Type: "github", Identity: "acme/module", Repository: "acme/module", Release: "v" + version},
		Archive:      Digest{SHA256: digestA},
		Manifest:     Digest{SHA256: digestB},
		Dependencies: map[string]string{},
		Executors: map[string]Executor{
			"release-core": {
				Protocol:  "xiron/executor/v1",
				Runtime:   "process",
				Artifacts: map[string]string{"linux-amd64": digestA},
			},
		},
	}
}

func sampleLock() Lock {
	lock := New()
	lock.Modules["@acme/leaf"] = sampleModule("1.2.0", "^1.0.0")
	root := sampleModule("2.0.0", "2.0.0")
	root.Dependencies["@acme/leaf"] = "^1.0.0"
	lock.Modules["@acme/root"] = root
	return lock
}

func TestCanonicalJSONAndRoundTripMatchV1FixtureShape(t *testing.T) {
	lock := sampleLock()
	data, err := lock.CanonicalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Index(string(data), "@acme/leaf") > strings.Index(string(data), "@acme/root") {
		t.Fatal("module map keys are not canonical")
	}
	path := filepath.Join(t.TempDir(), FileName)
	if err := WriteFileAtomic(path, lock); err != nil {
		t.Fatal(err)
	}
	got, err := ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, lock) {
		t.Fatalf("round trip mismatch: %#v != %#v", got, lock)
	}
	if err := WriteFileAtomic(path, lock); err != nil {
		t.Fatalf("atomic replacement: %v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".xiron-modules-") {
			t.Fatalf("staging file leaked: %s", entry.Name())
		}
	}
}

func TestValidateRejectsDependencyCyclesAndMissingLocks(t *testing.T) {
	lock := sampleLock()
	leaf := lock.Modules["@acme/leaf"]
	leaf.Dependencies = map[string]string{"@acme/root": "^2.0.0"}
	lock.Modules["@acme/leaf"] = leaf
	if err := lock.Validate(); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("cycle error = %v", err)
	}
	lock = sampleLock()
	root := lock.Modules["@acme/root"]
	root.Dependencies = map[string]string{"@acme/missing": "*"}
	lock.Modules["@acme/root"] = root
	if err := lock.Validate(); err == nil || !strings.Contains(err.Error(), "not locked") {
		t.Fatalf("missing dependency error = %v", err)
	}
}

func TestValidateRejectsConstraintMismatchAndInvalidArtifactMatrix(t *testing.T) {
	lock := sampleLock()
	root := lock.Modules["@acme/root"]
	root.Dependencies["@acme/leaf"] = "^2.0.0"
	lock.Modules["@acme/root"] = root
	if err := lock.Validate(); err == nil || !strings.Contains(err.Error(), "locked version") {
		t.Fatalf("constraint error = %v", err)
	}
	lock = sampleLock()
	leaf := lock.Modules["@acme/leaf"]
	leaf.Executors["release-core"] = Executor{Protocol: "xiron/executor/v1", Runtime: "process", Artifacts: map[string]string{}}
	lock.Modules["@acme/leaf"] = leaf
	if err := lock.Validate(); err == nil {
		t.Fatal("empty artifact matrix accepted")
	}
}

func TestReadRejectsUnknownFieldsAndOversizedLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), FileName)
	data := []byte(`{"apiVersion":"xiron/module-lock/v1","kind":"module-lock","lockVersion":1,"modules":{},"timestamp":"forbidden"}`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadFile(path); err == nil {
		t.Fatal("unknown field accepted")
	}
	if err := os.WriteFile(path, make([]byte, maxLockBytes+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadFile(path); err == nil {
		t.Fatal("oversized lock accepted")
	}
}

func TestValidateRejectsMalformedIdentityAndDigest(t *testing.T) {
	lock := sampleLock()
	module := lock.Modules["@acme/leaf"]
	module.Archive.SHA256 = "sha256:xyz"
	lock.Modules["@acme/leaf"] = module
	if err := lock.Validate(); err == nil {
		t.Fatal("malformed digest accepted")
	}
	lock = sampleLock()
	module = lock.Modules["@acme/leaf"]
	module.Version = "1.2.0-rc.1"
	lock.Modules["@acme/leaf"] = module
	if err := lock.Validate(); err == nil {
		t.Fatal("prerelease selected by stable constraint")
	}
}

func TestUpdateSerializesConcurrentModuleLockChanges(t *testing.T) {
	root := t.TempDir()
	const count = 20
	var wg sync.WaitGroup
	errs := make(chan error, count)
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- Update(context.Background(), root, func(lock *Lock) error {
				id := fmt.Sprintf("@acme/module-%02d", i)
				lock.Modules[id] = sampleModule("1.0.0", "1.0.0")
				return nil
			})
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	got, err := ReadFile(filepath.Join(root, FileName))
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Modules) != count {
		t.Fatalf("locked modules = %d, want %d", len(got.Modules), count)
	}
}

func TestUpdateFailurePreservesPreviousLock(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, FileName)
	initial := sampleLock()
	if err := WriteFileAtomic(path, initial); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sentinel := fmt.Errorf("reject update")
	err = Update(context.Background(), root, func(lock *Lock) error {
		delete(lock.Modules, "@acme/leaf")
		return sentinel
	})
	if err != sentinel {
		t.Fatalf("Update error = %v, want %v", err, sentinel)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(before) {
		t.Fatal("failed update modified the existing lockfile")
	}
}

func TestReadRejectsSymlinkLockFile(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "outside.json")
	if err := os.WriteFile(target, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, FileName)
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if _, err := ReadFile(link); err == nil {
		t.Fatal("symlink lockfile was accepted")
	}
}

func TestReadAcceptsRepositoryV1SchemaFixture(t *testing.T) {
	path := filepath.Join("..", "..", "schemas", "fixtures", "modules-lock.valid.json")
	lock, err := ReadFile(path)
	if err != nil {
		t.Fatalf("read V1 schema fixture: %v", err)
	}
	if len(lock.Modules) != 1 {
		t.Fatalf("fixture modules = %d, want 1", len(lock.Modules))
	}
}

func TestValidateRejectsMissingRequestedConstraint(t *testing.T) {
	lock := sampleLock()
	module := lock.Modules["@acme/leaf"]
	module.Requested = ""
	lock.Modules["@acme/leaf"] = module
	if err := lock.Validate(); err == nil {
		t.Fatal("lock entry without requested constraint was accepted")
	}
}

func TestValidateBoundsAggregateDependencyEdges(t *testing.T) {
	lock := New()
	const parents = maxLockModules - 17
	shared := make([]string, 17)
	for i := range shared {
		shared[i] = fmt.Sprintf("@acme/shared-%02d", i)
		lock.Modules[shared[i]] = sampleModule("1.0.0", "1.0.0")
	}
	for i := 0; i < parents; i++ {
		module := sampleModule("1.0.0", "1.0.0")
		module.Dependencies = make(map[string]string, len(shared))
		for _, id := range shared {
			module.Dependencies[id] = "1.0.0"
		}
		lock.Modules[fmt.Sprintf("@acme/parent-%04d", i)] = module
	}
	if len(lock.Modules) != maxLockModules {
		t.Fatalf("constructed %d Modules, want %d", len(lock.Modules), maxLockModules)
	}
	if err := lock.Validate(); !errors.Is(err, ErrLockLimit) {
		t.Fatalf("Validate error = %v, want ErrLockLimit", err)
	}
}
