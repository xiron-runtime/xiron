// Package modulelock implements the xiron.modules.lock V1 contract.
package modulelock

import (
 "bytes"
 "crypto/sha256"
 "encoding/hex"
 "encoding/json"
 "errors"
 "fmt"
 "io"
 "os"
 "path/filepath"
 "regexp"
 "sort"
 "strings"

 "github.com/xiron-runtime/xiron/shared/runtimepin"

 "github.com/Masterminds/semver/v3"
)

const (
 FileName = "xiron.modules.lock"
 Kind = "module-lock"
 APIVersion = "xiron/module-lock/v1"
 LockVersion = 1
 maxLockBytes = 16 << 20
)

var (
 ErrInvalidLock = errors.New("invalid Module lock")
 ErrDependencyCycle = errors.New("Module dependency cycle")
 ErrIntegrityConflict = errors.New("Module version has conflicting artifact identity")
 moduleIDPattern = regexp.MustCompile(`^@[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?/[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?$`)
 executorIDPattern = regexp.MustCompile(`^[a-z][a-z0-9]*(?:[-_.][a-z0-9]+)*$`)
 targetPattern = regexp.MustCompile(`^[a-z0-9]+(?:-[a-z0-9]+)+$`)
)

type Lock struct {
 APIVersion string `json:"apiVersion"`
 Kind string `json:"kind"`
 LockVersion int `json:"lockVersion"`
 Project *Project `json:"project,omitempty"`
 Modules map[string]Module `json:"modules"`
}
type Project struct {
 Name string `json:"name,omitempty"`
 Version string `json:"version,omitempty"`
}
type Source struct {
 Type string `json:"type"`
 Identity string `json:"identity"`
 Repository string `json:"repository,omitempty"`
 Release string `json:"release,omitempty"`
 Asset string `json:"asset,omitempty"`
}
type Digest struct { SHA256 string `json:"sha256"` }
type Executor struct {
 Protocol string `json:"protocol"`
 Runtime string `json:"runtime"`
 Artifacts map[string]string `json:"artifacts"`
}
type Module struct {
 Requested string `json:"requested"`
 Version string `json:"version"`
 Source Source `json:"source"`
 Registry string `json:"registry,omitempty"`
 Archive Digest `json:"archive"`
 Manifest Digest `json:"manifest"`
 Dependencies map[string]string `json:"dependencies"`
 Executors map[string]Executor `json:"executors"`
}

func New() Lock { return Lock{APIVersion:APIVersion, Kind:Kind, LockVersion:LockVersion, Modules:map[string]Module{}} }

func ValidateID(id string) error {
 if !moduleIDPattern.MatchString(id) { return fmt.Errorf("Module ID must use canonical @scope/name form: %q", id) }
 return nil
}
func validDigest(value string) bool {
 raw, ok := strings.CutPrefix(value, "sha256:")
 if !ok || len(raw)!=sha256.Size*2 { return false }
 b, err := hex.DecodeString(raw)
 return err==nil && len(b)==sha256.Size && strings.ToLower(raw)==raw
}

func (l Lock) Validate() error {
 if l.APIVersion!=APIVersion || l.Kind!=Kind || l.LockVersion!=LockVersion {
  return fmt.Errorf("%w: expected apiVersion=%s kind=%s lockVersion=%d",ErrInvalidLock,APIVersion,Kind,LockVersion)
 }
 if l.Modules==nil { return fmt.Errorf("%w: modules must be an object",ErrInvalidLock) }
 byID:=make(map[string]Module,len(l.Modules))
 for id,m:=range l.Modules {
  if err:=ValidateID(id); err!=nil { return fmt.Errorf("%w: %v",ErrInvalidLock,err) }
  version,err:=semver.StrictNewVersion(m.Version)
  if err!=nil || version.String()!=m.Version { return fmt.Errorf("%w: %s has invalid exact version %q",ErrInvalidLock,id,m.Version) }
  if _,err:=semver.NewConstraint(m.Requested); err!=nil { return fmt.Errorf("%w: %s has invalid requested constraint %q",ErrInvalidLock,id,m.Requested) }
  constraint,_:=semver.NewConstraint(m.Requested)
  if !constraint.Check(version) { return fmt.Errorf("%w: %s version %s does not satisfy requested %s",ErrInvalidLock,id,m.Version,m.Requested) }
  if m.Source.Type!="github" && m.Source.Type!="local" && m.Source.Type!="oci" && m.Source.Type!="custom" {
   return fmt.Errorf("%w: %s has unsupported source type %q",ErrInvalidLock,id,m.Source.Type)
  }
  if strings.TrimSpace(m.Source.Identity)=="" || strings.ContainsAny(m.Source.Identity,"\r\n\x00") {
   return fmt.Errorf("%w: %s source identity is required",ErrInvalidLock,id)
  }
  if !validDigest(m.Archive.SHA256) || !validDigest(m.Manifest.SHA256) {
   return fmt.Errorf("%w: %s has invalid archive or manifest digest",ErrInvalidLock,id)
  }
  if m.Dependencies==nil || m.Executors==nil || len(m.Executors)==0 {
   return fmt.Errorf("%w: %s must declare dependencies and at least one Executor",ErrInvalidLock,id)
  }
  for dep,raw:=range m.Dependencies {
   if err:=ValidateID(dep); err!=nil { return fmt.Errorf("%w: %s dependency: %v",ErrInvalidLock,id,err) }
   if _,err:=semver.NewConstraint(raw); err!=nil { return fmt.Errorf("%w: %s dependency %s has invalid constraint %q",ErrInvalidLock,id,dep,raw) }
  }
  for executorID,executor:=range m.Executors {
   if !executorIDPattern.MatchString(executorID) { return fmt.Errorf("%w: %s has invalid Executor ID %q",ErrInvalidLock,id,executorID) }
   if executor.Protocol!="xiron/executor/v1" || (executor.Runtime!="process" && executor.Runtime!="wasm") || len(executor.Artifacts)==0 {
    return fmt.Errorf("%w: %s Executor %s has invalid protocol, runtime, or empty artifacts",ErrInvalidLock,id,executorID)
   }
   for target,digest:=range executor.Artifacts {
    if !targetPattern.MatchString(target) || !validDigest(digest) { return fmt.Errorf("%w: %s Executor %s has invalid target or digest %q",ErrInvalidLock,id,executorID,target) }
   }
  }
  byID[id]=m
 }
 for id,m:=range byID {
  for dep,raw:=range m.Dependencies {
   selected,ok:=byID[dep]
   if !ok { return fmt.Errorf("%w: %s requires %s %s, but it is not locked",ErrInvalidLock,id,dep,raw) }
   c,_:=semver.NewConstraint(raw)
   v,_:=semver.StrictNewVersion(selected.Version)
   if !c.Check(v) { return fmt.Errorf("%w: %s requires %s %s, locked version is %s",ErrInvalidLock,id,dep,raw,selected.Version) }
  }
 }
 state:=make(map[string]uint8,len(byID))
 stack:=make([]string,0,len(byID))
 var visit func(string) error
 visit=func(id string) error {
  if state[id]==1 {
   start:=0
   for i,v:=range stack { if v==id { start=i; break } }
   cycle:=append(append([]string{},stack[start:]...),id)
   return fmt.Errorf("%w: %s",ErrDependencyCycle,strings.Join(cycle," -> "))
  }
  if state[id]==2 { return nil }
  state[id]=1; stack=append(stack,id)
  deps:=make([]string,0,len(byID[id].Dependencies))
  for dep:=range byID[id].Dependencies { deps=append(deps,dep) }
  sort.Strings(deps)
  for _,dep:=range deps { if err:=visit(dep); err!=nil { return err } }
  stack=stack[:len(stack)-1]; state[id]=2
  return nil
 }
 ids:=make([]string,0,len(byID))
 for id:=range byID { ids=append(ids,id) }
 sort.Strings(ids)
 for _,id:=range ids { if err:=visit(id); err!=nil { return err } }
 return nil
}

func (l Lock) CanonicalJSON() ([]byte,error) {
 if err:=l.Validate(); err!=nil { return nil,err }
 data,err:=json.MarshalIndent(l,"","  ")
 if err!=nil { return nil,fmt.Errorf("encode Module lock: %w",err) }
 return append(data,'\n'),nil
}

func ReadFile(path string) (Lock,error) {
 f,err:=os.Open(path); if err!=nil { return Lock{},err }; defer f.Close()
 info,err:=f.Stat(); if err!=nil { return Lock{},err }
 if !info.Mode().IsRegular() { return Lock{},fmt.Errorf("%w: lock path is not a regular file",ErrInvalidLock) }
 if info.Size()>maxLockBytes { return Lock{},fmt.Errorf("%w: lock exceeds %d bytes",ErrInvalidLock,maxLockBytes) }
 data,err:=io.ReadAll(io.LimitReader(f,maxLockBytes+1)); if err!=nil { return Lock{},err }
 if len(data)>maxLockBytes { return Lock{},fmt.Errorf("%w: lock exceeds %d bytes",ErrInvalidLock,maxLockBytes) }
 dec:=json.NewDecoder(bytes.NewReader(data)); dec.DisallowUnknownFields()
 var lock Lock
 if err:=dec.Decode(&lock); err!=nil { return Lock{},fmt.Errorf("%w: decode: %v",ErrInvalidLock,err) }
 if err:=dec.Decode(new(any)); err!=io.EOF { return Lock{},fmt.Errorf("%w: trailing JSON content",ErrInvalidLock) }
 if err:=lock.Validate(); err!=nil { return Lock{},err }
 return lock,nil
}


// Update serializes a project lockfile read-modify-write transaction across
// Xiron processes. The guard file is persistent and must never be unlinked.
// A failed mutation or validation leaves the previous lockfile untouched.
func Update(ctx context.Context, projectRoot string, mutate func(*Lock) error) error {
 if ctx == nil { return errors.New("Module lock update context is nil") }
 if mutate == nil { return errors.New("Module lock update callback is nil") }
 root, err := filepath.Abs(projectRoot)
 if err != nil { return fmt.Errorf("resolve project root: %w", err) }
 info, err := os.Stat(root)
 if err != nil { return fmt.Errorf("inspect project root: %w", err) }
 if !info.IsDir() { return fmt.Errorf("project root is not a directory: %s", root) }
 guardDir := filepath.Join(root, ".xiron")
 if err := os.MkdirAll(guardDir, 0o700); err != nil { return fmt.Errorf("create project lock directory: %w", err) }
 guard, err := runtimepin.Acquire(ctx, filepath.Join(guardDir, "modules.lock.guard"), runtimepin.Exclusive)
 if err != nil { return fmt.Errorf("lock project Module dependencies: %w", err) }
 defer guard.Close()
 if err := ctx.Err(); err != nil { return err }
 path := filepath.Join(root, FileName)
 lock, err := ReadFile(path)
 if errors.Is(err, os.ErrNotExist) { lock = New() } else if err != nil { return err }
 if err := mutate(&lock); err != nil { return err }
 if err := ctx.Err(); err != nil { return err }
 if err := WriteFileAtomic(path, lock); err != nil { return fmt.Errorf("publish Module lock: %w", err) }
 return nil
}

func WriteFileAtomic(path string,lock Lock) error {
 data,err:=lock.CanonicalJSON(); if err!=nil { return err }
 dir:=filepath.Dir(path); if err:=os.MkdirAll(dir,0o755); err!=nil { return err }
 f,err:=os.CreateTemp(dir,".xiron-modules-*.tmp"); if err!=nil { return err }
 tmp:=f.Name(); defer os.Remove(tmp)
 if err:=f.Chmod(0o644); err!=nil { _=f.Close(); return err }
 if _,err:=f.Write(data); err!=nil { _=f.Close(); return err }
 if err:=f.Sync(); err!=nil { _=f.Close(); return err }
 if err:=f.Close(); err!=nil { return err }
 return replaceFile(tmp,path)
}
