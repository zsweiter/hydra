//go:build sqlite || !(redis || postgres)

package main

import "testing"

func TestDefaultSQLitePath(t *testing.T) {
	for in, want := range map[string]string{
		"":                              "hydra.db",
		"/var/lib/hydra":                "/var/lib/hydra/hydra.db",
		"/var/lib/hydra:/var/lib/other": "/var/lib/hydra/hydra.db",
	} {
		if got := defaultSQLitePath(in); got != want {
			t.Errorf("defaultSQLitePath(%q) = %q, want %q", in, got, want)
		}
	}
}
