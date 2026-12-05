//go:build sqlite || !(redis || postgres)

package main

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/zsweiter/hydra/storage"
	"github.com/zsweiter/hydra/storage/sqlite"
)

func init() {
	defaultStore = "sqlite:" + defaultSQLitePath(os.Getenv("STATE_DIRECTORY"))
	registerStore(storeDriver{
		name:     "sqlite",
		prefixes: []string{"sqlite:"},
		open: func(dsn string) (storage.ScheduleStore, error) {
			return sqlite.New(strings.TrimPrefix(dsn, "sqlite:"))
		},
	})
}

// defaultSQLitePath is hydra.db in the state directory systemd
// gives the unit (StateDirectory=, which sets STATE_DIRECTORY,
// a colon-separated list when several are set), or in the
// working directory otherwise (/data in the image).
func defaultSQLitePath(stateDir string) string {
	if dir, _, _ := strings.Cut(stateDir, ":"); dir != "" {
		return filepath.Join(dir, "hydra.db")
	}

	return "hydra.db"
}
