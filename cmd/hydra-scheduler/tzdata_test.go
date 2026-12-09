package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestTzdataSource(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "tzdata.zi"), []byte("# version 2099z\nR x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ZONEINFO", dir)
	src, v := tzdataSource()
	if src != "ZONEINFO="+dir || v != "2099z" {
		t.Fatalf("got %q %q", src, v)
	}

	t.Setenv("ZONEINFO", "")
	if src, _ := tzdataSource(); src == "none" {
		t.Skip("no zone database on this host")
	}
}
