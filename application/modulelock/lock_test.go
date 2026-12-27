package modulelock

import (
 "os"
 "path/filepath"
 "reflect"
 "strings"
 "testing"
)

const digestA = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const digestB = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func sampleLock() Lock {
 l := New()
 l.Modules = []Module{
  {ID:"@acme/leaf", Version:"1.2.0", Source:"https://registry.example/acme/leaf", ArchiveDigest:digestA, ManifestDigest:digestB, Executors:map[string]string{"linux/amd64":digestA}},
  {ID:"@acme/root", Version:"2.0.0", Source:"https://registry.example/acme/root", ArchiveDigest:digestB, ManifestDigest:digestA, Dependencies:map[string]string{"@acme/leaf":"^1.0.0"}},
 }
 return l
}

func TestCanonicalJSONSortsModulesAndRoundTrips(t *testing.T) {
 lock := sampleLock()
 lock.Modules[0], lock.Modules[1] = lock.Modules[1], lock.Modules[0]
 data, err := lock.CanonicalJSON()
 if err != nil { t.Fatal(err) }
 if strings.Index(string(data), "@acme/leaf") > strings.Index(string(data), "@acme/root") { t.Fatal("modules are not sorted") }
 path := filepath.Join(t.TempDir(), FileName)
 if err := WriteFileAtomic(path, lock); err != nil { t.Fatal(err) }
 got, err := ReadFile(path)
 if err != nil { t.Fatal(err) }
 want := sampleLock()
 if !reflect.DeepEqual(got, want) { t.Fatalf("round trip mismatch: %#v != %#v", got, want) }
 if err := WriteFileAtomic(path, lock); err != nil { t.Fatalf("atomic replacement: %v", err) }
 entries, err := os.ReadDir(filepath.Dir(path))
 if err != nil { t.Fatal(err) }
 for _, entry := range entries { if strings.HasPrefix(entry.Name(), ".xiron-modules-") { t.Fatalf("staging file leaked: %s", entry.Name()) } }
}

func TestValidateRejectsDependencyCyclesAndMissingLocks(t *testing.T) {
 lock := sampleLock()
 lock.Modules[0].Dependencies = map[string]string{"@acme/root":"^2.0.0"}
 if err := lock.Validate(); err == nil || !strings.Contains(err.Error(), "cycle") { t.Fatalf("cycle error = %v", err) }
 lock = sampleLock()
 lock.Modules[0].Dependencies = map[string]string{"@acme/missing":"*"}
 if err := lock.Validate(); err == nil || !strings.Contains(err.Error(), "not locked") { t.Fatalf("missing dependency error = %v", err) }
}

func TestValidateRejectsConflictingDuplicateAndConstraintMismatch(t *testing.T) {
 lock := sampleLock()
 duplicate := lock.Modules[0]
 duplicate.ArchiveDigest = digestB
 lock.Modules = append(lock.Modules, duplicate)
 if err := lock.Validate(); err == nil || !strings.Contains(err.Error(), "conflicting") { t.Fatalf("conflict error = %v", err) }
 lock = sampleLock()
 lock.Modules[1].Dependencies["@acme/leaf"] = "^2.0.0"
 if err := lock.Validate(); err == nil || !strings.Contains(err.Error(), "locked version") { t.Fatalf("constraint error = %v", err) }
}

func TestReadRejectsUnknownFieldsAndOversizedLock(t *testing.T) {
 path := filepath.Join(t.TempDir(), FileName)
 if err := os.WriteFile(path, []byte(`{"apiVersion":"xiron/module-lock/v1","kind":"module-lock","modules":[],"timestamp":"forbidden"}`), 0o600); err != nil { t.Fatal(err) }
 if _, err := ReadFile(path); err == nil { t.Fatal("unknown field accepted") }
 if err := os.WriteFile(path, make([]byte, maxLockBytes+1), 0o600); err != nil { t.Fatal(err) }
 if _, err := ReadFile(path); err == nil { t.Fatal("oversized lock accepted") }
}

func TestValidateRejectsMalformedIdentityAndDigest(t *testing.T) {
 lock := sampleLock()
 lock.Modules[0].ID = "acme/leaf"
 if err := lock.Validate(); err == nil { t.Fatal("non-scoped ID accepted") }
 lock = sampleLock()
 lock.Modules[0].ManifestDigest = "sha256:xyz"
 if err := lock.Validate(); err == nil { t.Fatal("malformed digest accepted") }
}
