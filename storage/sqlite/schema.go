package sqlite

import (
	"context"

	"fmt"

	_ "github.com/mattn/go-sqlite3"
	"github.com/zsweiter/hydra/domain"
)

// use ha_* prefix for prevent name colision if user provided external conection
func (s *Storage) migrate() error {
	// The schema the binary carries: everything when built for
	// the embedded library, and only what the scheduler uses
	// when built with the hydra_scheduler tag (see
	// schema_scheduler.go): no worker tables that would read as
	// dead weight in a scheduler-only deployment.
	_, err := s.db.ExecContext(context.Background(), `
		CREATE TABLE IF NOT EXISTS ha_jobs (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			queue TEXT NOT NULL,
			data BLOB,
			metadata TEXT DEFAULT '{}',
			run_at INTEGER NOT NULL,
			priority INTEGER DEFAULT 0,
			status TEXT NOT NULL DEFAULT 'pending',
			attempts INTEGER DEFAULT 0,
			max_attempts INTEGER DEFAULT 3,
			backoff_type INTEGER DEFAULT 1,
			backoff_base_ms INTEGER DEFAULT 100,
			backoff_max_ms INTEGER DEFAULT 10000,
			schedule_id TEXT,
			idempotency_key TEXT DEFAULT '',
			group_name TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		);
		
		CREATE TABLE IF NOT EXISTS ha_leases (
			job_id TEXT PRIMARY KEY REFERENCES ha_jobs(id),
			worker_id TEXT NOT NULL,
			expires_at INTEGER NOT NULL
		);
		
		CREATE TABLE IF NOT EXISTS ha_schedules (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			queue TEXT NOT NULL,
			data BLOB,
			metadata TEXT DEFAULT '{}',
			rule_type TEXT NOT NULL DEFAULT '',
			rule_expression TEXT DEFAULT '',
			rule_interval_ms INTEGER DEFAULT 0,
			rule_interval_nanos INTEGER DEFAULT 0,
			start_at INTEGER,
			end_at INTEGER,
			timezone TEXT DEFAULT 'UTC',
			rule_offset_nanos INTEGER DEFAULT 0,
			status INTEGER NOT NULL DEFAULT 0,
			misfire_policy INTEGER NOT NULL DEFAULT 0,
			last_run_at INTEGER,
			next_run_at INTEGER,
			priority INTEGER DEFAULT 0,
			max_jobs INTEGER DEFAULT 0,
			generated_jobs INTEGER DEFAULT 0,
			version INTEGER NOT NULL DEFAULT 0,
			shard INTEGER NOT NULL DEFAULT 0,
			group_name TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		);

		CREATE TABLE IF NOT EXISTS ha_instances (
			id TEXT PRIMARY KEY,
			expires_at INTEGER NOT NULL
		);
	`)
	if err != nil {
		return err
	}

	if !schedulerOnly {
		// Worker-only tables: queue pausing and dead letters
		// belong to the embedded library's worker pool; a
		// scheduler-only database never uses them.
		if _, err := s.db.ExecContext(context.Background(), `
			CREATE TABLE IF NOT EXISTS ha_paused_queues (
				queue TEXT PRIMARY KEY
			);

			CREATE TABLE IF NOT EXISTS ha_dead_letters (
				id TEXT PRIMARY KEY,
				queue TEXT NOT NULL,
				payload BLOB,
				error TEXT DEFAULT '',
				failed_at INTEGER NOT NULL,
				attempts INTEGER DEFAULT 0
			);
		`); err != nil {
			return err
		}
	}

	if _, err := s.addColumnIfMissing("ha_schedules", "rule_offset_nanos", "INTEGER DEFAULT 0"); err != nil {
		return err
	}
	if _, err := s.addColumnIfMissing("ha_schedules", "version", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		return err
	}
	// A job given new data while it runs keeps it here until it
	// runs again (storage.RunningJobInterrupter).
	if _, err := s.addColumnIfMissing("ha_leases", "interrupted", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		return err
	}
	if _, err := s.addColumnIfMissing("ha_leases", "next_data", "BLOB"); err != nil {
		return err
	}
	if added, err := s.addColumnIfMissing("ha_schedules", "shard", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		return err
	} else if added {
		if err := s.backfillShards(); err != nil {
			return err
		}
	}

	// Rows stored before groups existed belong to none.
	if _, err := s.addColumnIfMissing("ha_schedules", "group_name", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if _, err := s.addColumnIfMissing("ha_jobs", "group_name", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}

	// Finished and cancelled schedules and completed jobs stay
	// as history; these indexes keep the hot paths (active
	// schedules, a schedule's jobs, expired leases) from
	// scanning it.
	//
	// idx_jobs_claim matches ClaimJobs' ORDER BY run_at,
	// priority, so claiming never sorts jobs due at the same
	// time; it replaces idx_jobs_queue_status.
	//
	// The group indexes are partial: most rows have no group,
	// so writing them costs nothing there and the hot paths
	// never touch them. Queries by group repeat
	// "group_name <> ''" so the planner can use them. Status
	// trails id in idx_schedules_group so member pages and
	// counts by status read the index alone.
	_, err = s.db.ExecContext(context.Background(), `
		DROP INDEX IF EXISTS idx_jobs_queue_status;
		CREATE INDEX IF NOT EXISTS idx_jobs_claim ON ha_jobs(queue, status, run_at, priority);
		CREATE INDEX IF NOT EXISTS idx_jobs_status_updated ON ha_jobs(status, updated_at);
		CREATE INDEX IF NOT EXISTS idx_schedules_status ON ha_schedules(status, updated_at);
		CREATE INDEX IF NOT EXISTS idx_schedules_due ON ha_schedules(status, next_run_at, shard);
		CREATE INDEX IF NOT EXISTS idx_jobs_schedule ON ha_jobs(schedule_id, updated_at);
		CREATE INDEX IF NOT EXISTS idx_leases_expires ON ha_leases(expires_at);
		CREATE INDEX IF NOT EXISTS idx_schedules_group ON ha_schedules(group_name, id, status) WHERE group_name <> '';
		CREATE INDEX IF NOT EXISTS idx_jobs_group_status ON ha_jobs(group_name, status) WHERE group_name <> '';
		CREATE INDEX IF NOT EXISTS idx_jobs_group_updated ON ha_jobs(group_name, updated_at) WHERE group_name <> '';
	`)
	return err
}

// addColumnIfMissing upgrades tables created by older
// versions, which CREATE TABLE IF NOT EXISTS leaves as is.
func (s *Storage) addColumnIfMissing(table, column, definition string) (bool, error) {
	var count int
	err := s.db.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = ?`, table, column,
	).Scan(&count)
	if err != nil || count > 0 {
		return false, err
	}

	_, err = s.db.ExecContext(context.Background(),
		fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s`, table, column, definition))
	return err == nil, err
}

// backfillShards sets the shard of schedules stored before the
// column existed; it is computed in Go, not in SQL.
func (s *Storage) backfillShards() error {
	ctx := context.Background()
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM ha_schedules`)
	if err != nil {
		return err
	}

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return err
		}
		ids = append(ids, id)
	}

	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	defer func() { _ = tx.Rollback() }()
	for _, id := range ids {
		if _, err := tx.ExecContext(ctx, `UPDATE ha_schedules SET shard = ? WHERE id = ?`, domain.ScheduleShard(id), id); err != nil {
			return err
		}
	}

	return tx.Commit()
}
