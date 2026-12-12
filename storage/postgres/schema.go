package postgres

import (
	"context"
	"errors"

	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// migrationLock serialises migrations of instances starting
// together; CREATE ... IF NOT EXISTS alone can race.
const migrationLock = 0x6879647261 // "hydra"

// schemaVersion is bumped whenever migrate changes the schema.
// An instance finding it current runs no DDL: even a no-op
// CREATE INDEX IF NOT EXISTS locks its table, and could
// deadlock with instances already running.
//
// The version is signed by flavor: the full schema records
// +schemaVersion, the scheduler-only one (hydra_scheduler tag)
// -schemaVersion. A database built for one flavor is upgraded
// by the other on its next boot instead of being skipped: the
// full schema is a superset, and every DDL is idempotent.
const schemaVersion = 4

// current reports whether the stored version is up to date for
// this build's flavor.
func current(version int) bool {
	if schedulerOnly {
		return version <= -schemaVersion || version >= schemaVersion
	}
	return version >= schemaVersion
}

// recordVersion is the version this build's flavor stores.
func recordVersion() int {
	if schedulerOnly {
		return -schemaVersion
	}
	return schemaVersion
}

// migrate creates or upgrades the schema, retrying when it
// deadlocks with running instances (an upgrade while older
// ones keep working).
func (s *Storage) migrate(ctx context.Context) error {
	for attempt := 1; ; attempt++ {
		err := s.migrateOnce(ctx)
		var pgErr *pgconn.PgError
		if err == nil || attempt == 5 || !errors.As(err, &pgErr) ||
			(pgErr.Code != "40P01" && pgErr.Code != "55P03") { // deadlock, lock not available
			return err
		}
		time.Sleep(time.Duration(attempt) * 200 * time.Millisecond)
	}
}

func (s *Storage) migrateOnce(ctx context.Context) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLock); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS ha_schema (version INTEGER NOT NULL)`); err != nil {
		return err
	}

	var version int
	if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(version), 0) FROM ha_schema`).Scan(&version); err != nil {
		return err
	}

	if current(version) {
		return tx.Commit(ctx)
	}

	// Fail fast rather than queue behind running instances;
	// migrate retries.
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '5s'`); err != nil {
		return err
	}

	// Finished and cancelled schedules and completed jobs stay
	// as history (until purged). The indexes on hot paths are
	// partial, so they hold only the pending jobs or active
	// schedules however large the history grows:
	//
	//   - idx_jobs_claim matches ClaimJobs' ORDER BY run_at,
	//     priority, so claiming never sorts jobs due together.
	//   - idx_jobs_scheduled serves promotion and the
	//     dispatcher's next wake-up, idx_jobs_completed purges.
	//   - idx_schedules_window serves window loads and
	//     idx_schedules_changed the syncs between instances.
	//   - the group indexes are partial on group_name <> '', so
	//     ungrouped rows (most of them) are never written to
	//     them. Schedule members page in byte order (COLLATE
	//     "C"), as IDs compare in Go.
	_, err = tx.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS ha_jobs (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			queue TEXT NOT NULL,
			data BYTEA,
			metadata TEXT NOT NULL DEFAULT '{}',
			run_at BIGINT NOT NULL,
			priority INTEGER NOT NULL DEFAULT 0,
			status TEXT NOT NULL DEFAULT 'pending',
			attempts INTEGER NOT NULL DEFAULT 0,
			max_attempts INTEGER NOT NULL DEFAULT 3,
			backoff_type INTEGER NOT NULL DEFAULT 1,
			backoff_base_ms BIGINT NOT NULL DEFAULT 100,
			backoff_max_ms BIGINT NOT NULL DEFAULT 10000,
			schedule_id TEXT,
			idempotency_key TEXT NOT NULL DEFAULT '',
			created_at BIGINT NOT NULL,
			updated_at BIGINT NOT NULL
		);
		DROP INDEX IF EXISTS idx_jobs_queue_status;
		CREATE INDEX IF NOT EXISTS idx_jobs_claim ON ha_jobs(queue, run_at, priority) WHERE status = 'pending';
		CREATE INDEX IF NOT EXISTS idx_jobs_scheduled ON ha_jobs(run_at) WHERE status = 'scheduled';
		CREATE INDEX IF NOT EXISTS idx_jobs_completed ON ha_jobs(updated_at) WHERE status = 'completed';
		CREATE INDEX IF NOT EXISTS idx_jobs_schedule ON ha_jobs(schedule_id, updated_at);
		-- Groups (schema version 4); a constant default adds the
		-- column without rewriting the table.
		ALTER TABLE ha_jobs ADD COLUMN IF NOT EXISTS group_name TEXT NOT NULL DEFAULT '';
		CREATE INDEX IF NOT EXISTS idx_jobs_group_status ON ha_jobs(group_name, status) WHERE group_name <> '';
		CREATE INDEX IF NOT EXISTS idx_jobs_group_updated ON ha_jobs(group_name, updated_at) WHERE group_name <> '';

		CREATE TABLE IF NOT EXISTS ha_leases (
			job_id TEXT PRIMARY KEY REFERENCES ha_jobs(id) ON DELETE CASCADE,
			worker_id TEXT NOT NULL,
			expires_at BIGINT NOT NULL
		);
		CREATE INDEX IF NOT EXISTS idx_leases_expires ON ha_leases(expires_at);
		-- A job given new data while it runs keeps it here until
		-- it runs again (storage.RunningJobInterrupter).
		ALTER TABLE ha_leases ADD COLUMN IF NOT EXISTS interrupted BOOLEAN NOT NULL DEFAULT false;
		ALTER TABLE ha_leases ADD COLUMN IF NOT EXISTS next_data BYTEA;

		CREATE TABLE IF NOT EXISTS ha_schedules (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			queue TEXT NOT NULL,
			data BYTEA,
			metadata TEXT NOT NULL DEFAULT '{}',
			rule_type TEXT NOT NULL DEFAULT '',
			rule_expression TEXT NOT NULL DEFAULT '',
			rule_interval_ms BIGINT NOT NULL DEFAULT 0,
			rule_interval_nanos BIGINT NOT NULL DEFAULT 0,
			start_at BIGINT,
			end_at BIGINT,
			timezone TEXT NOT NULL DEFAULT 'UTC',
			rule_offset_nanos BIGINT NOT NULL DEFAULT 0,
			status INTEGER NOT NULL DEFAULT 0,
			misfire_policy INTEGER NOT NULL DEFAULT 0,
			last_run_at BIGINT,
			next_run_at BIGINT,
			priority INTEGER NOT NULL DEFAULT 0,
			max_jobs INTEGER NOT NULL DEFAULT 0,
			generated_jobs INTEGER NOT NULL DEFAULT 0,
			version BIGINT NOT NULL DEFAULT 0,
			shard INTEGER NOT NULL DEFAULT 0,
			created_at BIGINT NOT NULL,
			updated_at BIGINT NOT NULL
		);
		CREATE INDEX IF NOT EXISTS idx_schedules_status ON ha_schedules(status, updated_at);
		DROP INDEX IF EXISTS idx_schedules_due;
		CREATE INDEX IF NOT EXISTS idx_schedules_window ON ha_schedules(next_run_at NULLS FIRST, shard) WHERE status = 0;
		CREATE INDEX IF NOT EXISTS idx_schedules_changed ON ha_schedules(updated_at) WHERE status = 0;
		ALTER TABLE ha_schedules ADD COLUMN IF NOT EXISTS group_name TEXT NOT NULL DEFAULT '';
		CREATE INDEX IF NOT EXISTS idx_schedules_group ON ha_schedules(group_name, id COLLATE "C") WHERE group_name <> '';

		CREATE TABLE IF NOT EXISTS ha_instances (
			id TEXT PRIMARY KEY,
			expires_at BIGINT NOT NULL
		);
	`)
	if err != nil {
		return err
	}

	if !schedulerOnly {
		// Worker-only tables: queue pausing and dead letters
		// belong to the embedded library's worker pool; a
		// scheduler-only database never uses them.
		if _, err := tx.Exec(ctx, `
			CREATE TABLE IF NOT EXISTS ha_paused_queues (
				queue TEXT PRIMARY KEY
			);

			CREATE TABLE IF NOT EXISTS ha_dead_letters (
				id TEXT PRIMARY KEY,
				queue TEXT NOT NULL,
				payload BYTEA,
				error TEXT NOT NULL DEFAULT '',
				failed_at BIGINT NOT NULL,
				attempts INTEGER NOT NULL DEFAULT 0
			);
		`); err != nil {
			return err
		}
	}

	if _, err := tx.Exec(ctx, `DELETE FROM ha_schema`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO ha_schema(version) VALUES ($1)`, recordVersion()); err != nil {
		return err
	}

	return tx.Commit(ctx)
}
