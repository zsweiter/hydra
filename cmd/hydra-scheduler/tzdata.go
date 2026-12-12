package main

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// zoneDirs are where Go looks for the zone database on Unix,
// after $ZONEINFO and before the copy embedded with the
// timetzdata tag (time/zoneinfo_unix.go).
var zoneDirs = []string{
	"/usr/share/zoneinfo/",
	"/usr/share/lib/zoneinfo/",
	"/usr/lib/locale/TZ/",
	"/etc/zoneinfo/",
}

// tzdataSource reports where zone rules come from, as Go finds
// them, and the database version when it is written down
// (tzdata.zi). A zone's rules change with new releases: an
// occurrence keeps its local time with the database it runs on.
func tzdataSource() (source, version string) {
	if z := os.Getenv("ZONEINFO"); z != "" {
		return "ZONEINFO=" + z, tzdataVersion(z)
	}
	for _, dir := range zoneDirs {
		if _, err := os.Stat(filepath.Join(dir, "UTC")); err == nil {
			return "system " + dir, tzdataVersion(dir)
		}
	}
	if _, err := time.LoadLocation("America/Santiago"); err == nil {
		return "embedded", ""
	}
	return "none", ""
}

// tzdataVersion reads the release (2025b) from tzdata.zi in dir,
// "" when there is none (a zip, or a database without it).
func tzdataVersion(dir string) string {
	f, err := os.Open(filepath.Join(dir, "tzdata.zi"))
	if err != nil {
		return ""
	}
	defer func() { _ = f.Close() }()
	line, _ := bufio.NewReader(f).ReadString('\n')
	v, ok := strings.CutPrefix(strings.TrimSpace(line), "# version ")
	if !ok {
		return ""
	}
	return v
}
