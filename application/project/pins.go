package project

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
)

const executorsFile = "executors.json"

// ExecutorPin pins one resolved executor requirement into a project. `xiron
// add` writes these so a developer can record the exact version of an executor
// a project depends on, independently of the installed-artifact store.
type ExecutorPin struct {
	// Type is the executor logical name (e.g. github:read).
	Type string `json:"type"`

	// Version is the exact installed version that satisfied the requirement.
	Version string `json:"version"`

	// Registry is the registry the artifact was obtained from.
	Registry string `json:"registry,omitempty"`

	// Digest is the verified artifact digest recorded at install time.
	Digest         string `json:"digest,omitempty"`
	ArtifactDigest string `json:"artifactDigest,omitempty"`
}

// ExecutorsFile is the project-pinned executor requirement record persisted to
// .xiron/executors.json. Pins are ordered by insertion; a type appears once.
type ExecutorsFile struct {
	Pins []ExecutorPin `json:"pins"`
}

// ExecutorsFilePath returns the path of the project's pinned-executor record
// inside its .xiron directory.
func ExecutorsFilePath(projectRoot string) string {
	return filepath.Join(projectRoot, xironDirectory, executorsFile)
}

// LoadExecutorsFile reads the pinned-executor record written by SaveExecutorsFile.
// A missing record is not an error; it yields an empty file.
func LoadExecutorsFile(projectRoot string) (ExecutorsFile, error) {
	data, err := os.ReadFile(ExecutorsFilePath(projectRoot))
	if err != nil {
		if os.IsNotExist(err) {
			return ExecutorsFile{}, nil
		}
		return ExecutorsFile{}, fmt.Errorf("read pinned executors: %w", err)
	}
	var file ExecutorsFile
	if err := json.Unmarshal(data, &file); err != nil {
		return ExecutorsFile{}, fmt.Errorf("decode pinned executors: %w", err)
	}
	if file.Pins == nil {
		file.Pins = []ExecutorPin{}
	}
	return file, nil
}

// SaveExecutorsFile persists a pinned-executor record for projectRoot.
func SaveExecutorsFile(projectRoot string, file ExecutorsFile) error {
	if file.Pins == nil {
		file.Pins = []ExecutorPin{}
	}
	path := ExecutorsFilePath(projectRoot)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create .xiron directory: %w", err)
	}
	data, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return fmt.Errorf("encode pinned executors: %w", err)
	}
	if err := writeExecutorsFileAtomically(path, data); err != nil {
		return fmt.Errorf("write pinned executors: %w", err)
	}
	return nil
}

// writeExecutorsFileAtomically publishes a complete lock file or leaves the
// previous version intact. The staged file and containing directory are synced
// so a successful return has a durable rename boundary.
func writeExecutorsFileAtomically(path string, data []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".executors-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if err := f.Chmod(0o644); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := io.Copy(f, bytes.NewReader(data)); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// Upsert pins pin, replacing any existing pin for the same type or appending a
// new entry when the type is not pinned yet.
func (f *ExecutorsFile) Upsert(pin ExecutorPin) {
	for i := range f.Pins {
		if f.Pins[i].Type == pin.Type {
			f.Pins[i] = pin
			return
		}
	}
	f.Pins = append(f.Pins, pin)
}
