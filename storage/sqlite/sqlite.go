// Package sqlite implements storage.Storage using SQLite in WAL mode.
//
// This driver uses github.com/mattn/go-sqlite3 (CGo). Builds require
// a C compiler and CGO_ENABLED=1.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

// Storage implements storage.Storage backed by SQLite.
type Storage struct {
	// db is the single writer connection: SQLite serialises
	// writes anyway, and one connection avoids busy retries.
	db *sql.DB

	// reads is a pool of read-only connections. In WAL mode
	// readers do not wait for the writer, so window loads and
	// payload lookups run while claims are written. It is db
	// itself for an in-memory or caller-provided database.
	reads *sql.DB
}

var (
	_ storage.Storage               = (*Storage)(nil)
	_ storage.LightScheduleLoader   = (*Storage)(nil)
	_ storage.ScheduleBatchRemover  = (*Storage)(nil)
	_ storage.PendingJobDataUpdater = (*Storage)(nil)
	_ storage.RunningJobInterrupter = (*Storage)(nil)
)

// stmtCacheSize is how many prepared statements each
// connection opened by New caches (go-sqlite3's
// _stmt_cache_size). Statements are keyed by their SQL text:
// the store issues a few dozen distinct ones, plus IN lists
// whose length varies with the batch.
const stmtCacheSize = 128

// Use wraps an open database and initialises the schema. Reads
// and writes share it. Its statement cache, if any, is up to
// the caller's DSN (_stmt_cache_size).
func Use(db *sql.DB) (*Storage, error) {
	db.SetMaxOpenConns(1) // SQLite serialises writes anyway

	s := &Storage{db: db, reads: db}

	// run migration on startup
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("sqlite migrate: %w", err)
	}

	return s, nil
}

// New opens a SQLite database file and initialises the schema.
//
// It runs in WAL mode with synchronous=FULL: every commit is on
// disk before it returns, so neither a process crash nor a
// power loss loses an acknowledged write. One connection
// writes; a pool of read-only connections reads concurrently.
func New(path string) (*Storage, error) {
	connStr := path
	if connStr == "" {
		connStr = "file:hydra.db"
	}
	sep := "?"
	if strings.Contains(connStr, "?") {
		sep = "&"
	}
	// _stmt_cache_size keeps up to stmtCacheSize prepared
	// statements per connection (least recently used evicted),
	// so the hot queries are not parsed and planned again on
	// every call.
	params := "_journal_mode=WAL&_synchronous=FULL&_busy_timeout=5000&_stmt_cache_size=" + strconv.Itoa(stmtCacheSize)

	db, err := sql.Open("sqlite3", connStr+sep+params+"&_txlock=immediate")
	if err != nil {
		return nil, fmt.Errorf("sqlite open: %w", err)
	}
	s, err := Use(db)
	if err != nil {
		return nil, err
	}

	// An in-memory database is private to its connection: a
	// second pool would see another, empty one.
	if strings.Contains(connStr, "mode=memory") || strings.Contains(connStr, ":memory:") {
		return s, nil
	}

	reads, err := sql.Open("sqlite3", connStr+sep+params+"&mode=ro")
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("sqlite open: %w", err)
	}

	reads.SetMaxOpenConns(max(runtime.GOMAXPROCS(0), 4))
	s.reads = reads
	return s, nil
}

func (s *Storage) Stats(ctx context.Context) (storage.Stats, error) {
	var st storage.Stats
	st.ReadyCount = make(map[domain.QueueName]int64)

	rows, err := s.reads.QueryContext(ctx, `SELECT queue, COUNT(*) FROM ha_jobs WHERE status = 'pending' AND run_at <= ? GROUP BY queue`, time.Now().UnixMilli())
	if err != nil {
		return st, err
	}

	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var q domain.QueueName
		var c int64
		if err := rows.Scan(&q, &c); err != nil {
			return st, err
		}
		st.ReadyCount[q] = c
	}

	_ = s.reads.QueryRowContext(ctx, `SELECT COUNT(*) FROM ha_jobs WHERE status='scheduled'`).Scan(&st.ScheduledCount)
	// A scheduler-only build has no ha_dead_letters: the DLQ
	// count is zero by construction.
	if !schedulerOnly {
		_ = s.reads.QueryRowContext(ctx, `SELECT COUNT(*) FROM ha_dead_letters`).Scan(&st.DLQCount)
	}
	_ = s.reads.QueryRowContext(ctx, `SELECT COUNT(*) FROM ha_leases`).Scan(&st.LeaseCount)

	return st, nil
}

func (s *Storage) Close() error {
	var err error
	if s.reads != s.db {
		err = s.reads.Close()
	}

	return errors.Join(err, s.db.Close())
}

var _ storage.ClaimConcurrencyLimiter = (*Storage)(nil)
