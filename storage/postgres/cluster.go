package postgres

import (
	"context"
	"time"

	"github.com/zsweiter/hydra/domain"

	"github.com/jackc/pgx/v5"
)

func (s *Storage) PurgeHistory(ctx context.Context, before time.Time, limit int) (int, error) {
	jobs, err := s.exec(ctx, true, `DELETE FROM ha_jobs WHERE id IN (
		SELECT id FROM ha_jobs WHERE status = 'completed' AND updated_at < $1 LIMIT $2)`,
		before.UnixMilli(), limit)
	if err != nil {
		return 0, err
	}

	schedules, err := s.exec(ctx, true, `DELETE FROM ha_schedules WHERE id IN (
		SELECT id FROM ha_schedules WHERE status = ANY($1) AND updated_at < $2 LIMIT $3)`,
		[]int32{int32(domain.ScheduleFinished), int32(domain.ScheduleCancelled), int32(domain.ScheduleArchived)},
		before.UnixMilli(), limit)
	if err != nil {
		return 0, err
	}

	return int(jobs.RowsAffected() + schedules.RowsAffected()), nil
}

func (s *Storage) Heartbeat(ctx context.Context, instanceID string, ttl time.Duration) ([]string, error) {
	now := time.Now()
	var expires *int64
	if ttl > 0 {
		ms := now.Add(ttl).UnixMilli()
		expires = &ms
	}

	// One statement: drop expired members (and this one when
	// leaving), renew this one, list the others alive.
	var live []string
	err := s.query(ctx, true, func(rows pgx.Rows) error {
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return err
			}
			live = append(live, id)
		}
		return nil
	}, `
		WITH expired AS (
			DELETE FROM ha_instances WHERE expires_at <= $3 OR (id = $1 AND $2::bigint IS NULL)
		), renewed AS (
			INSERT INTO ha_instances(id, expires_at) SELECT $1, $2 WHERE $2::bigint IS NOT NULL
			ON CONFLICT (id) DO UPDATE SET expires_at = EXCLUDED.expires_at
			RETURNING id
		)
		SELECT id FROM ha_instances WHERE expires_at > $3 AND id <> $1
		UNION SELECT id FROM renewed
		ORDER BY id`,
		instanceID, expires, now.UnixMilli())
	return live, err
}
