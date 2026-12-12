package sqlite

import (
	"context"

	_ "github.com/mattn/go-sqlite3"
	"github.com/zsweiter/hydra/domain"
	"time"
)

func (s *Storage) PurgeHistory(ctx context.Context, before time.Time, limit int) (int, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM ha_jobs WHERE rowid IN (
		SELECT rowid FROM ha_jobs WHERE status = 'completed' AND updated_at < ? LIMIT ?)`,
		before.UnixMilli(), limit)
	if err != nil {
		return 0, err
	}
	jobs, _ := res.RowsAffected()

	res, err = s.db.ExecContext(ctx, `DELETE FROM ha_schedules WHERE rowid IN (
		SELECT rowid FROM ha_schedules WHERE status IN (?, ?, ?) AND updated_at < ? LIMIT ?)`,
		int(domain.ScheduleFinished), int(domain.ScheduleCancelled), int(domain.ScheduleArchived),
		before.UnixMilli(), limit)
	if err != nil {
		return 0, err
	}
	schedules, _ := res.RowsAffected()

	return int(jobs + schedules), nil
}

func (s *Storage) Heartbeat(ctx context.Context, instanceID string, ttl time.Duration) ([]string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now()
	if ttl > 0 {
		_, err = tx.ExecContext(ctx, `INSERT INTO ha_instances(id, expires_at) VALUES(?, ?)
			ON CONFLICT(id) DO UPDATE SET expires_at = excluded.expires_at`, instanceID, now.Add(ttl).UnixMilli())
	} else {
		_, err = tx.ExecContext(ctx, `DELETE FROM ha_instances WHERE id = ?`, instanceID)
	}
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM ha_instances WHERE expires_at <= ?`, now.UnixMilli()); err != nil {
		return nil, err
	}

	rows, err := tx.QueryContext(ctx, `SELECT id FROM ha_instances ORDER BY id`)
	if err != nil {
		return nil, err
	}
	var live []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, err
		}
		live = append(live, id)
	}

	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return live, tx.Commit()
}

// MaxClaimConcurrency is 1: SQLite has one writer, so claims
// sent in parallel only wait for each other's lock (see
// storage.ClaimConcurrencyLimiter).
func (s *Storage) MaxClaimConcurrency() int { return 1 }
