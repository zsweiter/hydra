package main

import "testing"

func TestGetenvLegacyPrefix(t *testing.T) {
	clear(deprecatedEnv)
	t.Setenv("STORE", "")
	t.Setenv("HYDRA_STORE", "redis://legacy:6379/0")
	if got := getenv("STORE"); got != "redis://legacy:6379/0" {
		t.Fatalf("legacy name not read: %q", got)
	}
	if deprecatedEnv["HYDRA_STORE"] != "STORE" {
		t.Fatal("legacy name not reported")
	}

	clear(deprecatedEnv)
	clear(ignoredEnv)
	t.Setenv("STORE", "redis://new:6379/0")
	if got := getenv("STORE"); got != "redis://new:6379/0" {
		t.Fatalf("new name does not win: %q", got)
	}
	if len(deprecatedEnv) != 0 {
		t.Fatal("legacy reported as used though the new name is set")
	}
	if ignoredEnv["HYDRA_STORE"] != "STORE" {
		t.Fatalf("legacy set to another value not reported as ignored: %v", ignoredEnv)
	}

	clearSettings(t)
	t.Setenv("HYDRA_WINDOW", "PT2M")
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.window.String() != "2m0s" {
		t.Fatalf("legacy HYDRA_WINDOW ignored: %v", cfg.window)
	}
}

func TestGetenvRenamed(t *testing.T) {
	clear(deprecatedEnv)
	clear(ignoredEnv)
	t.Setenv("ADMIN_ADDR", "")
	t.Setenv("HYDRA_ADMIN_ADDR", "")
	t.Setenv("HYDRA_HTTP_ADDR", ":9090")
	if got := getenv("ADMIN_ADDR"); got != ":9090" {
		t.Fatalf("HYDRA_HTTP_ADDR not read for ADMIN_ADDR: %q", got)
	}
	if deprecatedEnv["HYDRA_HTTP_ADDR"] != "ADMIN_ADDR" {
		t.Fatalf("rename not reported: %v", deprecatedEnv)
	}

	// The image sets ADMIN_ADDR; an override of the old name is
	// ignored, and said so.
	t.Setenv("ADMIN_ADDR", ":8080")
	if got := getenv("ADMIN_ADDR"); got != ":8080" {
		t.Fatalf("new name does not win: %q", got)
	}
	if ignoredEnv["HYDRA_HTTP_ADDR"] != "ADMIN_ADDR" {
		t.Fatalf("ignored legacy name not reported: %v", ignoredEnv)
	}
}
