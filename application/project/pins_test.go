package project

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestExecutorsFileRoundTrip(t *testing.T) {
	root := t.TempDir()

	var file ExecutorsFile
	file.Upsert(ExecutorPin{Type: "github:read", Version: "1.0.0", Registry: "github", ArtifactDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
	file.Upsert(ExecutorPin{Type: "local:echo", Version: "0.2.0", Registry: "local"})

	if err := SaveExecutorsFile(root, file); err != nil {
		t.Fatalf("SaveExecutorsFile: %v", err)
	}

	got, err := LoadExecutorsFile(root)
	if err != nil {
		t.Fatalf("LoadExecutorsFile: %v", err)
	}
	if !reflect.DeepEqual(got, file) {
		t.Errorf("round-trip mismatch:\n got %+v\nwant %+v", got, file)
	}
}

func TestExecutorsFileUpsertReplacesByType(t *testing.T) {
	root := t.TempDir()

	var file ExecutorsFile
	file.Upsert(ExecutorPin{Type: "github:read", Version: "1.0.0"})
	file.Upsert(ExecutorPin{Type: "github:read", Version: "1.5.0", Registry: "github", ArtifactDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
	file.Upsert(ExecutorPin{Type: "other:tool", Version: "2.0.0"})

	if len(file.Pins) != 2 {
		t.Fatalf("pins = %d, want 2 after replacing a type", len(file.Pins))
	}
	if file.Pins[0].Version != "1.5.0" {
		t.Errorf("pins[0].Version = %q, want 1.5.0", file.Pins[0].Version)
	}
	if file.Pins[0].ArtifactDigest != "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" {
		t.Errorf("pins[0].ArtifactDigest = %q, want retained artifact digest", file.Pins[0].ArtifactDigest)
	}
	if file.Pins[0].Registry != "github" {
		t.Errorf("pins[0].Registry = %q, want github", file.Pins[0].Registry)
	}

	if err := SaveExecutorsFile(root, file); err != nil {
		t.Fatalf("SaveExecutorsFile: %v", err)
	}
	got, err := LoadExecutorsFile(root)
	if err != nil {
		t.Fatalf("LoadExecutorsFile: %v", err)
	}
	if len(got.Pins) != 2 {
		t.Fatalf("loaded pins = %d, want 2", len(got.Pins))
	}
}

func TestSaveExecutorsFileAtomicallyReplacesExistingFile(t *testing.T) {
	root := t.TempDir()
	first := ExecutorsFile{Pins: []ExecutorPin{{Type: "example:first", Version: "1.0.0"}}}
	if err := SaveExecutorsFile(root, first); err != nil {
		t.Fatalf("save initial pins: %v", err)
	}
	second := ExecutorsFile{Pins: []ExecutorPin{{Type: "example:second", Version: "2.0.0"}}}
	if err := SaveExecutorsFile(root, second); err != nil {
		t.Fatalf("replace pins: %v", err)
	}
	got, err := LoadExecutorsFile(root)
	if err != nil {
		t.Fatalf("load replaced pins: %v", err)
	}
	if !reflect.DeepEqual(got, second) {
		t.Fatalf("loaded pins = %#v, want %#v", got, second)
	}
	entries, err := os.ReadDir(filepath.Dir(ExecutorsFilePath(root)))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".executors-") {
			t.Fatalf("staging file leaked: %s", entry.Name())
		}
	}
}

func TestLockExecutorsFileSerializesConcurrentPinUpdates(t *testing.T) {
	root := t.TempDir()
	const count = 16
	var wg sync.WaitGroup
	errs := make(chan error, count)
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			unlock, err := LockExecutorsFile(context.Background(), root)
			if err != nil {
				errs <- err
				return
			}
			defer unlock()
			pins, err := LoadExecutorsFile(root)
			if err != nil {
				errs <- err
				return
			}
			pins.Upsert(ExecutorPin{Type: fmt.Sprintf("example:%d", i), Version: "1.0.0"})
			errs <- SaveExecutorsFile(root, pins)
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	got, err := LoadExecutorsFile(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Pins) != count {
		t.Fatalf("pins = %d, want %d", len(got.Pins), count)
	}
}

func TestExecutorsFileMissingIsEmpty(t *testing.T) {
	file, err := LoadExecutorsFile(t.TempDir())
	if err != nil {
		t.Fatalf("LoadExecutorsFile on missing record should be empty: %v", err)
	}
	if len(file.Pins) != 0 {
		t.Fatalf("pins = %d, want 0 for a missing record", len(file.Pins))
	}
}
