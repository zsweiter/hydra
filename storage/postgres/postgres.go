// Package postgres implements storage.Storage using PostgreSQL.
//
// It uses github.com/jackc/pgx natively (pure Go, no CGo): a
// connection pool, statements prepared once per connection, and
// batches that send several statements in one round trip.
// Several hydra instances can share one database: jobs are
// claimed with SELECT ... FOR UPDATE SKIP LOCKED, and schedule
// occurrences with a conditional UPDATE, so each is processed
// once.
package postgres

import (
	"context"

	"fmt"

	"time"

	"github.com/jackc/pgx/v5"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

// Storage implements storage.Storage backed by PostgreSQL.
type Storage struct {
	pool *pgxpool.Pool

	// relaxed commits bookkeeping without waiting for the WAL
	// flush (see WithRelaxedCommit).
	relaxed bool
}

var (
	_ storage.Storage               = (*Storage)(nil)
	_ storage.LightScheduleLoader   = (*Storage)(nil)
	_ storage.ScheduleBatchRemover  = (*Storage)(nil)
	_ storage.PendingJobDataUpdater = (*Storage)(nil)
	_ storage.RunningJobInterrupter = (*Storage)(nil)
)

// Option configures a Storage.
type Option func(*Storage)

// WithRelaxedCommit commits writes that can be redone without
// waiting for the WAL to reach disk (synchronous_commit = off):
// job leases, acknowledgements, retries, lease recovery,
// promotions, heartbeats and history purges. A database crash
// may then lose the last few hundred milliseconds of them, so
// some jobs run again (at least once, as after an instance
// crash); a process crash loses nothing. Schedules, claims and
// new jobs always wait for the flush.
func WithRelaxedCommit() Option {
	return func(s *Storage) { s.relaxed = true }
}

// New connects to the database at dsn, e.g.
// "postgres://user:pass@host:5432/hydra?sslmode=disable", and
// creates the schema if needed. Pool settings such as
// pool_max_conns go in the DSN.
func New(dsn string, opts ...Option) (*Storage, error) {
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres open: %w", err)
	}

	return Use(pool, opts...)
}

// Use wraps an open pool and creates the schema if needed.
// Tables are prefixed with ha_ to avoid colliding with the
// application's own.
func Use(pool *pgxpool.Pool, opts ...Option) (*Storage, error) {
	s := &Storage{pool: pool}
	for _, opt := range opts {
		opt(s)
	}

	if err := s.migrate(context.Background()); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres migrate: %w", err)
	}

	return s, nil
}

func (s *Storage) Stats(ctx context.Context) (storage.Stats, error) {
	st := storage.Stats{ReadyCount: make(map[domain.QueueName]int64)}

	err := s.query(ctx, false, func(rows pgx.Rows) error {
		for rows.Next() {
			var q string
			var c int64
			if err := rows.Scan(&q, &c); err != nil {
				return err
			}
			st.ReadyCount[domain.QueueName(q)] = c
		}
		return nil
	}, `SELECT queue, COUNT(*) FROM ha_jobs WHERE status = 'pending' AND run_at <= $1 GROUP BY queue`, time.Now().UnixMilli())
	if err != nil {
		return st, err
	}

	// A scheduler-only build has no ha_dead_letters: the DLQ
	// count is zero by construction.
	dlq := int64(0)
	if !schedulerOnly {
		if err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM ha_dead_letters`).Scan(&dlq); err != nil {
			return st, err
		}
	}
	st.DLQCount = dlq

	err = s.pool.QueryRow(ctx, `SELECT
		(SELECT COUNT(*) FROM ha_jobs WHERE status = 'scheduled'),
		(SELECT COUNT(*) FROM ha_leases)`).Scan(&st.ScheduledCount, &st.LeaseCount)
	return st, err
}

func (s *Storage) Close() error {
	s.pool.Close()
	return nil
}
