package modulelock

import (
 "context"
 "fmt"
 "os"
 "sync"
 "path/filepath"
 "reflect"
 "strings"
 "testing"
)

const digestA="sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const digestB="sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func sampleModule(version,requested string) Module {
 return Module{Requested:requested,Version:version,Source:Source{Type:"github",Identity:"acme/module",Repository:"acme/module",Release:"v"+version},Archive:Digest{SHA256:digestA},Manifest:Digest{SHA256:digestB},Dependencies:map[string]string{},Executors:map[string]Executor{"release-core":{Protocol:"xiron/executor/v1",Runtime:"process",Artifacts:map[string]string{"linux-amd64":digestA}}}}
}
func sampleLock() Lock {
 l:=New()
 l.Modules["@acme/leaf"]=sampleModule("1.2.0","^1.0.0")
 root:=sampleModule("2.0.0","2.0.0")
 root.Dependencies["@acme/leaf"]="^1.0.0"
 l.Modules["@acme/root"]=root
 return l
}
func TestCanonicalJSONAndRoundTripMatchV1FixtureShape(t *testing.T) {
 lock:=sampleLock()
 data,err:=lock.CanonicalJSON(); if err!=nil { t.Fatal(err) }
 if strings.Index(string(data),"@acme/leaf")>strings.Index(string(data),"@acme/root") { t.Fatal("module map keys are not canonical") }
 path:=filepath.Join(t.TempDir(),FileName)
 if err:=WriteFileAtomic(path,lock); err!=nil { t.Fatal(err) }
 got,err:=ReadFile(path); if err!=nil { t.Fatal(err) }
 if !reflect.DeepEqual(got,lock) { t.Fatalf("round trip mismatch: %#v != %#v",got,lock) }
 if err:=WriteFileAtomic(path,lock); err!=nil { t.Fatalf("atomic replacement: %v",err) }
 entries,err:=os.ReadDir(filepath.Dir(path)); if err!=nil { t.Fatal(err) }
 for _,e:=range entries { if strings.HasPrefix(e.Name(),".xiron-modules-") { t.Fatalf("staging file leaked: %s",e.Name()) } }
}
func TestValidateRejectsDependencyCyclesAndMissingLocks(t *testing.T) {
 l:=sampleLock(); leaf:=l.Modules["@acme/leaf"]; leaf.Dependencies=map[string]string{"@acme/root":"^2.0.0"}; l.Modules["@acme/leaf"]=leaf
 if err:=l.Validate(); err==nil || !strings.Contains(err.Error(),"cycle") { t.Fatalf("cycle error = %v",err) }
 l=sampleLock(); root:=l.Modules["@acme/root"]; root.Dependencies=map[string]string{"@acme/missing":"*"}; l.Modules["@acme/root"]=root
 if err:=l.Validate(); err==nil || !strings.Contains(err.Error(),"not locked") { t.Fatalf("missing dependency error = %v",err) }
}
func TestValidateRejectsConstraintMismatchAndInvalidArtifactMatrix(t *testing.T) {
 l:=sampleLock(); root:=l.Modules["@acme/root"]; root.Dependencies["@acme/leaf"]="^2.0.0"; l.Modules["@acme/root"]=root
 if err:=l.Validate(); err==nil || !strings.Contains(err.Error(),"locked version") { t.Fatalf("constraint error = %v",err) }
 l=sampleLock(); leaf:=l.Modules["@acme/leaf"]; leaf.Executors["release-core"]=Executor{Protocol:"xiron/executor/v1",Runtime:"process",Artifacts:map[string]string{}}; l.Modules["@acme/leaf"]=leaf
 if err:=l.Validate(); err==nil { t.Fatal("empty artifact matrix accepted") }
}
func TestReadRejectsUnknownFieldsAndOversizedLock(t *testing.T) {
 path:=filepath.Join(t.TempDir(),FileName)
 if err:=os.WriteFile(path,[]byte(`{"apiVersion":"xiron/module-lock/v1","kind":"module-lock","lockVersion":1,"modules":{},"timestamp":"forbidden"}`),0o600); err!=nil { t.Fatal(err) }
 if _,err:=ReadFile(path); err==nil { t.Fatal("unknown field accepted") }
 if err:=os.WriteFile(path,make([]byte,maxLockBytes+1),0o600); err!=nil { t.Fatal(err) }
 if _,err:=ReadFile(path); err==nil { t.Fatal("oversized lock accepted") }
}
func TestValidateRejectsMalformedIdentityAndDigest(t *testing.T) {
 l:=sampleLock(); m:=l.Modules["@acme/leaf"]; m.Archive.SHA256="sha256:xyz"; l.Modules["@acme/leaf"]=m
 if err:=l.Validate(); err==nil { t.Fatal("malformed digest accepted") }
 l=sampleLock(); m=l.Modules["@acme/leaf"]; m.Version="1.2.0-rc.1"; l.Modules["@acme/leaf"]=m
 if err:=l.Validate(); err==nil { t.Fatal("prerelease selected by stable constraint") }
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
 for err := range errs { if err != nil { t.Fatal(err) } }
 got, err := ReadFile(filepath.Join(root, FileName))
 if err != nil { t.Fatal(err) }
 if len(got.Modules) != count { t.Fatalf("locked modules = %d, want %d", len(got.Modules), count) }
}

func TestUpdateFailurePreservesPreviousLock(t *testing.T) {
 root := t.TempDir()
 path := filepath.Join(root, FileName)
 initial := sampleLock()
 if err := WriteFileAtomic(path, initial); err != nil { t.Fatal(err) }
 before, err := os.ReadFile(path)
 if err != nil { t.Fatal(err) }
 sentinel := fmt.Errorf("reject update")
 err = Update(context.Background(), root, func(lock *Lock) error {
  delete(lock.Modules, "@acme/leaf")
  return sentinel
 })
 if err != sentinel { t.Fatalf("Update error = %v, want %v", err, sentinel) }
 after, err := os.ReadFile(path)
 if err != nil { t.Fatal(err) }
 if string(after) != string(before) { t.Fatal("failed update modified the existing lockfile") }
}
