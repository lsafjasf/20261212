package catalog

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCreateLoadAndVerifyBlocks(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "data.bin")
	data := []byte("abcdefghijklmnopqrstuvwxyz")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	index, err := Create(path, 8)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if index.BlockCount() != 4 || index.BlockLength(3) != 2 {
		t.Fatalf("geometry = blocks %d last %d", index.BlockCount(), index.BlockLength(3))
	}
	loaded, err := Load(path, 1<<20)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !loaded.VerifyBlock(0, data[:8]) || loaded.VerifyBlock(0, data[1:9]) {
		t.Fatal("block verification mismatch")
	}
}

func TestLoadRejectsTamperedSidecar(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "data.bin")
	if err := os.WriteFile(path, []byte("0123456789abcdef"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Create(path, 8); err != nil {
		t.Fatal(err)
	}
	sidecar := SidecarPath(path)
	file, err := os.OpenFile(sidecar, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{0xff}, HeaderSize+3); err != nil {
		file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path, 1<<20); err == nil {
		t.Fatal("tampered catalog accepted")
	}
}

func TestLoadRejectsChangedDataAndLargeCatalog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "data.bin")
	if err := os.WriteFile(path, make([]byte, 64), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Create(path, 16); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, make([]byte, 63), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path, 1<<20); !errors.Is(err, ErrCatalogChanged) {
		t.Fatalf("changed data error = %v", err)
	}
	if err := os.WriteFile(path, make([]byte, 64), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Create(path, 16); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path, 1); err == nil {
		t.Fatal("catalog above digest budget accepted")
	}
}
