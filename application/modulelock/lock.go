// Package modulelock defines the deterministic, project-level Module dependency lock.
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
 "sort"
 "strings"

 "github.com/Masterminds/semver/v3"
)

const (
 FileName = "xiron.modules.lock"
 Kind = "module-lock"
 APIVersion = "xiron/module-lock/v1"
 maxLockBytes = 16 << 20
)

var (
 ErrInvalidLock = errors.New("invalid Module lock")
 ErrDependencyCycle = errors.New("Module dependency cycle")
 ErrIntegrityConflict = errors.New("Module version has conflicting artifact identity")
)

type Lock struct {
 APIVersion string `json:"apiVersion"`
 Kind string `json:"kind"`
 Modules []Module `json:"modules"`
}

type Module struct {
 ID string `json:"id"`
 Version string `json:"version"`
 Source string `json:"source"`
 ArchiveDigest string `json:"archiveDigest"`
 ManifestDigest string `json:"manifestDigest"`
 Dependencies map[string]string `json:"dependencies,omitempty"`
 Executors map[string]string `json:"executors,omitempty"`
}

func New() Lock { return Lock{APIVersion: APIVersion, Kind: Kind, Modules: []Module{}} }

func (l Lock) Validate() error {
 if l.APIVersion != APIVersion || l.Kind != Kind {
  return fmt.Errorf("%w: expected %s %s", ErrInvalidLock, APIVersion, Kind)
 }
 byID := make(map[string]Module, len(l.Modules))
 for i, m := range l.Modules {
  if err := ValidateID(m.ID); err != nil { return fmt.Errorf("%w: modules[%d]: %v", ErrInvalidLock, i, err) }
  if _, err := semver.StrictNewVersion(m.Version); err != nil { return fmt.Errorf("%w: Module %s has invalid exact version %q", ErrInvalidLock, m.ID, m.Version) }
  if strings.TrimSpace(m.Source) == "" || strings.ContainsAny(m.Source, "\r\n\x00") {
   return fmt.Errorf("%w: Module %s has no valid immutable source identity", ErrInvalidLock, m.ID)
  }
  if !validDigest(m.ArchiveDigest) || !validDigest(m.ManifestDigest) {
   return fmt.Errorf("%w: Module %s has invalid archive or manifest digest", ErrInvalidLock, m.ID)
  }
  if previous, ok := byID[m.ID]; ok {
   if previous.Version != m.Version || previous.ArchiveDigest != m.ArchiveDigest || previous.ManifestDigest != m.ManifestDigest || previous.Source != m.Source {
    return fmt.Errorf("%w: %s@%s", ErrIntegrityConflict, m.ID, m.Version)
   }
   return fmt.Errorf("%w: duplicate Module %s", ErrInvalidLock, m.ID)
  }
  for dep, constraint := range m.Dependencies {
   if err := ValidateID(dep); err != nil { return fmt.Errorf("%w: %s dependency: %v", ErrInvalidLock, m.ID, err) }
   if _, err := semver.NewConstraint(constraint); err != nil { return fmt.Errorf("%w: %s dependency %s has invalid constraint %q", ErrInvalidLock, m.ID, dep, constraint) }
  }
  for target, digest := range m.Executors {
   if strings.TrimSpace(target) == "" || strings.ContainsAny(target, "\r\n\x00") || !validDigest(digest) {
    return fmt.Errorf("%w: %s has invalid Executor target %q or digest", ErrInvalidLock, m.ID, target)
   }
  }
  byID[m.ID] = m
 }
 for id, m := range byID {
  for dep, constraint := range m.Dependencies {
   selected, ok := byID[dep]
   if !ok { return fmt.Errorf("%w: %s requires %s %s, but it is not locked", ErrInvalidLock, id, dep, constraint) }
   c, _ := semver.NewConstraint(constraint)
   v, _ := semver.StrictNewVersion(selected.Version)
   if !c.Check(v) { return fmt.Errorf("%w: %s requires %s %s, locked version is %s", ErrInvalidLock, id, dep, constraint, selected.Version) }
  }
 }
 state := make(map[string]uint8, len(byID))
 stack := make([]string, 0, len(byID))
 var visit func(string) error
 visit = func(id string) error {
  switch state[id] {
  case 1:
   start := 0
   for i, value := range stack { if value == id { start = i; break } }
   cycle := append(append([]string{}, stack[start:]...), id)
   return fmt.Errorf("%w: %s", ErrDependencyCycle, strings.Join(cycle, " -> "))
  case 2: return nil
  }
  state[id] = 1
  stack = append(stack, id)
  deps := make([]string, 0, len(byID[id].Dependencies))
  for dep := range byID[id].Dependencies { deps = append(deps, dep) }
  sort.Strings(deps)
  for _, dep := range deps { if err := visit(dep); err != nil { return err } }
  stack = stack[:len(stack)-1]
  state[id] = 2
  return nil
 }
 ids := make([]string, 0, len(byID))
 for id := range byID { ids = append(ids, id) }
 sort.Strings(ids)
 for _, id := range ids { if err := visit(id); err != nil { return err } }
 return nil
}

func ValidateID(id string) error {
 if len(id) < 4 || id[0] != '@' || strings.Count(id, "/") != 1 { return fmt.Errorf("Module ID must use @scope/name: %q", id) }
 parts := strings.SplitN(id[1:], "/", 2)
 for _, part := range parts {
  if part == "" || part == "." || part == ".." { return fmt.Errorf("invalid Module ID %q", id) }
  for _, r := range part {
   if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.') {
    return fmt.Errorf("invalid Module ID %q", id)
   }
  }
 }
 return nil
}

func validDigest(value string) bool {
 raw, ok := strings.CutPrefix(value, "sha256:")
 if !ok || len(raw) != sha256.Size*2 { return false }
 decoded, err := hex.DecodeString(raw)
 return err == nil && len(decoded) == sha256.Size
}

func (l Lock) CanonicalJSON() ([]byte, error) {
 if err := l.Validate(); err != nil { return nil, err }
 normalized := l
 normalized.Modules = append([]Module(nil), l.Modules...)
 sort.Slice(normalized.Modules, func(i, j int) bool { return normalized.Modules[i].ID < normalized.Modules[j].ID })
 data, err := json.MarshalIndent(normalized, "", "  ")
 if err != nil { return nil, fmt.Errorf("encode Module lock: %w", err) }
 return append(data, '\n'), nil
}

func ReadFile(path string) (Lock, error) {
 f, err := os.Open(path)
 if err != nil { return Lock{}, err }
 defer f.Close()
 info, err := f.Stat()
 if err != nil { return Lock{}, err }
 if !info.Mode().IsRegular() { return Lock{}, fmt.Errorf("%w: lock path is not a regular file", ErrInvalidLock) }
 if info.Size() > maxLockBytes { return Lock{}, fmt.Errorf("%w: lock exceeds %d bytes", ErrInvalidLock, maxLockBytes) }
 data, err := io.ReadAll(io.LimitReader(f, maxLockBytes+1))
 if err != nil { return Lock{}, err }
 if len(data) > maxLockBytes { return Lock{}, fmt.Errorf("%w: lock exceeds %d bytes", ErrInvalidLock, maxLockBytes) }
 decoder := json.NewDecoder(bytes.NewReader(data))
 decoder.DisallowUnknownFields()
 var lock Lock
 if err := decoder.Decode(&lock); err != nil { return Lock{}, fmt.Errorf("%w: decode: %v", ErrInvalidLock, err) }
 if err := decoder.Decode(new(any)); err != io.EOF { return Lock{}, fmt.Errorf("%w: trailing JSON content", ErrInvalidLock) }
 if err := lock.Validate(); err != nil { return Lock{}, err }
 return lock, nil
}

func WriteFileAtomic(path string, lock Lock) error {
 data, err := lock.CanonicalJSON()
 if err != nil { return err }
 dir := filepath.Dir(path)
 if err := os.MkdirAll(dir, 0o755); err != nil { return err }
 f, err := os.CreateTemp(dir, ".xiron-modules-*.tmp")
 if err != nil { return err }
 tmp := f.Name()
 defer os.Remove(tmp)
 if err := f.Chmod(0o644); err != nil { _ = f.Close(); return err }
 if _, err := f.Write(data); err != nil { _ = f.Close(); return err }
 if err := f.Sync(); err != nil { _ = f.Close(); return err }
 if err := f.Close(); err != nil { return err }
 if err := replaceFile(tmp, path); err != nil { return err }
 return nil
}
