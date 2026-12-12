package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"time"
)

// relaxedBatch wraps sql in a transaction that does not wait
// for the WAL flush, to send in a single round trip. Its
// results are BEGIN, SET, sql, COMMIT.
func relaxedBatch(sql string, args ...any) *pgx.Batch {
	b := &pgx.Batch{}
	b.Queue(`BEGIN`)
	b.Queue(`SET LOCAL synchronous_commit = off`)
	b.Queue(sql, args...)
	b.Queue(`COMMIT`)
	return b
}

// exec runs one statement, relaxed (see WithRelaxedCommit)
// when asked and enabled.
func (s *Storage) exec(ctx context.Context, relaxed bool, sql string, args ...any) (pgconn.CommandTag, error) {
	if !relaxed || !s.relaxed {
		return s.pool.Exec(ctx, sql, args...)
	}

	br := s.pool.SendBatch(ctx, relaxedBatch(sql, args...))
	defer func() { _ = br.Close() }()

	var tag pgconn.CommandTag
	for i := range 4 {
		t, err := br.Exec()
		if err != nil {
			return tag, err
		}
		if i == 2 {
			tag = t
		}
	}

	return tag, br.Close()
}

// query runs one statement returning rows, relaxed as exec.
func (s *Storage) query(ctx context.Context, relaxed bool, scan func(pgx.Rows) error, sql string, args ...any) error {
	if !relaxed || !s.relaxed {
		rows, err := s.pool.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		if err := scan(rows); err != nil {
			return err
		}
		return rows.Err()
	}

	br := s.pool.SendBatch(ctx, relaxedBatch(sql, args...))
	defer func() { _ = br.Close() }()

	for range 2 {
		if _, err := br.Exec(); err != nil {
			return err
		}
	}
	if err := scanAll(br, scan); err != nil {
		return err
	}
	if _, err := br.Exec(); err != nil {
		return err
	}

	return br.Close()
}

// scanAll reads the next result of a batch with scan.
func scanAll(br pgx.BatchResults, scan func(pgx.Rows) error) error {
	rows, err := br.Query()
	if err != nil {
		return err
	}
	if err := scan(rows); err != nil {
		rows.Close()
		return err
	}

	rows.Close()
	return rows.Err()
}

func optMillis(t *time.Time) *int64 {
	if t == nil {
		return nil
	}
	ms := t.UnixMilli()
	return &ms
}

func optTime(v *int64) *time.Time {
	if v == nil {
		return nil
	}
	t := time.UnixMilli(*v)
	return &t
}

// limitOrAll maps a non-positive limit to NULL, which LIMIT
// reads as no limit.
func limitOrAll(limit int) *int64 {
	if limit <= 0 {
		return nil
	}
	l := int64(limit)
	return &l
}
