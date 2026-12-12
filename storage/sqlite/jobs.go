package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
	"github.com/zsweiter/hydra/storage/internal/codec"
)

func (s *Storage) SaveJob(ctx context.Context, job *domain.Job) error {
	return saveJob(ctx, s.db, job)
}

// execer is satisfied by *sql.DB and *sql.Tx.
type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func saveJob(ctx context.Context, db execer, job *domain.Job) error {
	now := time.Now()
	meta := codec.MarshalMap(job.Metadata)

	if job.CreatedAt.IsZero() {
		job.CreatedAt = now
	}

	job.UpdatedAt = now
	job.Status = domain.StatusPending

	status := "pending"

	if job.RunAt.After(now) {
		status = "scheduled"
	}

	query := `
		INSERT INTO ha_jobs (
			id,
			name,
			queue,
			data,
			metadata,
			run_at,
			priority,
			status,
			attempts,
			max_attempts,
			backoff_type,
			backoff_base_ms,
			backoff_max_ms,
			schedule_id,
			idempotency_key,
			group_name,
			created_at,
			updated_at
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			name = excluded.name,
			queue = excluded.queue,
			data = excluded.data,
			metadata = excluded.metadata,
			run_at = excluded.run_at,
			priority = excluded.priority,
			status = excluded.status,
			attempts = excluded.attempts,
			max_attempts = excluded.max_attempts,
			backoff_type = excluded.backoff_type,
			backoff_base_ms = excluded.backoff_base_ms,
			backoff_max_ms = excluded.backoff_max_ms,
			schedule_id = excluded.schedule_id,
			idempotency_key = excluded.idempotency_key,
			group_name = excluded.group_name,
			updated_at = excluded.updated_at
	`

	_, err := db.ExecContext(
		ctx,
		query,
		job.ID,
		job.Name,
		job.Queue,
		job.Data,
		meta,
		job.RunAt.UnixMilli(),
		job.Priority,
		status,
		job.Attempts,
		job.MaxAttempts,
		int(job.Backoff.Type),
		job.Backoff.BaseMs,
		job.Backoff.MaxMs,
		nilStr(job.ScheduleID),
		job.IdempotencyKey,
		job.Group,
		job.CreatedAt.UnixMilli(),
		job.UpdatedAt.UnixMilli(),
	)

	return err
}

func (s *Storage) RemoveJob(ctx context.Context, queue domain.QueueName, jobID string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM ha_jobs WHERE id = ? AND queue = ? AND status NOT IN ('processing','completed')`, jobID, string(queue))
	if err != nil {
		return err
	}

	if n, _ := res.RowsAffected(); n > 0 {
		return nil
	}

	var one int
	err = s.db.QueryRowContext(ctx, `SELECT 1 FROM ha_jobs WHERE id = ? AND queue = ?`, jobID, string(queue)).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %s", storage.ErrJobNotFound, jobID)
	}

	if err != nil {
		return err
	}

	return fmt.Errorf("%w: %s", storage.ErrJobNotRemovable, jobID)
}

const jobColumns = `id, name, queue, data, metadata, run_at, priority, status,
	attempts, max_attempts, backoff_type, backoff_base_ms, backoff_max_ms,
	schedule_id, idempotency_key, group_name, created_at, updated_at`

func scanJob(row scanner) (*domain.Job, error) {
	job := &domain.Job{}
	var meta, statusStr string
	var runAt, createdAt, updatedAt int64
	var schedID sql.NullString
	var backoffType int

	if err := row.Scan(
		&job.ID, &job.Name, &job.Queue, &job.Data, &meta, &runAt, &job.Priority, &statusStr,
		&job.Attempts, &job.MaxAttempts, &backoffType, &job.Backoff.BaseMs, &job.Backoff.MaxMs,
		&schedID, &job.IdempotencyKey, &job.Group, &createdAt, &updatedAt,
	); err != nil {
		return nil, err
	}

	job.Status = domain.ParseJobStatus(statusStr)
	job.Backoff.Type = domain.BackoffType(backoffType)
	job.RunAt = time.UnixMilli(runAt)
	job.CreatedAt = time.UnixMilli(createdAt)
	job.UpdatedAt = time.UnixMilli(updatedAt)
	if schedID.Valid {
		job.ScheduleID = &schedID.String
	}
	job.Metadata = codec.UnmarshalMap(meta)
	return job, nil
}

func (s *Storage) ListJobs(ctx context.Context, q storage.JobQuery) ([]*domain.Job, error) {
	before := q.Before
	if before.IsZero() {
		before = time.Now().Add(time.Millisecond)
	}

	if q.ScheduleID == "" && q.Group == "" {
		return nil, nil
	}

	where := `WHERE updated_at < ?`
	args := []any{before.UnixMilli()}
	if q.ScheduleID != "" {
		where += ` AND schedule_id = ?`
		args = append(args, q.ScheduleID)
	}
	if q.Group != "" {
		where += ` AND group_name = ? AND group_name <> ''`
		args = append(args, q.Group)
	}

	if len(q.Statuses) > 0 {
		var stored []any
		for _, st := range q.Statuses {
			stored = append(stored, st.String())
			// A job not yet due is stored as 'scheduled': pending,
			// as the other stores read it.
			if st == domain.StatusPending {
				stored = append(stored, "scheduled")
			}
		}
		where += ` AND status IN (` + placeholders(len(stored)) + `)`
		args = append(args, stored...)
	}
	args = append(args, limitOrAll(q.Limit))

	rows, err := s.reads.QueryContext(ctx, `SELECT `+jobColumns+` FROM ha_jobs `+where+` ORDER BY updated_at DESC LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var result []*domain.Job
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, job)
	}

	return result, rows.Err()
}

// GroupJobCounts counts the jobs of a group by status. A job
// not yet due is stored as 'scheduled' but counts as pending,
// as the other stores report it.
func (s *Storage) GroupJobCounts(ctx context.Context, group string) (map[domain.JobStatus]int64, error) {
	counts := map[domain.JobStatus]int64{}
	if group == "" {
		return counts, nil
	}

	rows, err := s.reads.QueryContext(ctx,
		`SELECT status, COUNT(*) FROM ha_jobs WHERE group_name = ? AND group_name <> '' GROUP BY status`, group)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var status string
		var n int64
		if err := rows.Scan(&status, &n); err != nil {
			return nil, err
		}
		counts[domain.ParseJobStatus(status)] += n
	}
	return counts, rows.Err()
}

func (s *Storage) ClaimJobs(ctx context.Context, queue domain.QueueName, workerID string, n int, ttl time.Duration) ([]storage.LeasedJob, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `SELECT `+jobColumns+` FROM ha_jobs
		WHERE queue = ? AND status = 'pending' ORDER BY run_at, priority LIMIT ?`, queue, n)
	if err != nil {
		return nil, err
	}

	var jobs []*domain.Job
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		jobs = append(jobs, job)
	}
	_ = rows.Close()

	if len(jobs) == 0 {
		return nil, nil
	}

	// Mark as processing and insert leases, one statement each.
	now := time.Now()
	expires := now.Add(ttl).UnixMilli()
	ids := make([]any, len(jobs))
	leases := make([]any, 0, 3*len(jobs))
	result := make([]storage.LeasedJob, len(jobs))
	for i, job := range jobs {
		job.Status = domain.StatusProcessing
		job.UpdatedAt = now
		ids[i] = job.ID
		leases = append(leases, job.ID, workerID, expires)
		result[i] = storage.LeasedJob{Job: job}
	}

	if _, err := tx.ExecContext(ctx, `UPDATE ha_jobs SET status = 'processing', updated_at = ? WHERE id IN (`+placeholders(len(ids))+`)`,
		append([]any{now.UnixMilli()}, ids...)...); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO ha_leases(job_id, worker_id, expires_at) VALUES `+
		strings.TrimSuffix(strings.Repeat("(?,?,?),", len(jobs)), ","), leases...); err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return result, nil
}

func (s *Storage) AckJobs(ctx context.Context, jobIDs []string) error {
	if len(jobIDs) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	for chunk := range slices.Chunk(jobIDs, maxParams-1) {
		ids := anySlice(chunk)
		if _, err := tx.ExecContext(ctx, `DELETE FROM ha_leases WHERE job_id IN (`+placeholders(len(ids))+`)`, ids...); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE ha_jobs SET status = 'completed', updated_at = ? WHERE id IN (`+placeholders(len(ids))+`)`,
			append([]any{time.Now().UnixMilli()}, ids...)...); err != nil {
			return err
		}
	}

	return tx.Commit()
}

func (s *Storage) ExtendLease(ctx context.Context, jobID string, ttl time.Duration) error {
	var interrupted bool
	err := s.db.QueryRowContext(ctx, `UPDATE ha_leases SET expires_at = ? WHERE job_id = ? RETURNING interrupted`,
		time.Now().Add(ttl).UnixMilli(), jobID).Scan(&interrupted)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("lease not found: %s", jobID)
	}
	if err != nil {
		return err
	}
	if interrupted {
		return storage.ErrInterrupted
	}
	return nil
}

func (s *Storage) InterruptRunningJobs(ctx context.Context, scheduleID string, data []byte) ([]string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	// Back to the data they run with: nothing to run again.
	if _, err := tx.ExecContext(ctx, `UPDATE ha_leases SET interrupted = 0, next_data = NULL
		WHERE interrupted = 1 AND job_id IN (SELECT id FROM ha_jobs WHERE schedule_id = ? AND status = 'processing' AND data IS ?)`,
		scheduleID, data); err != nil {
		return nil, err
	}

	rows, err := tx.QueryContext(ctx, `SELECT j.id FROM ha_jobs j JOIN ha_leases l ON l.job_id = j.id
		WHERE j.schedule_id = ? AND j.status = 'processing' AND j.data IS NOT ?`, scheduleID, data)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}

	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for chunk := range slices.Chunk(ids, maxParams-1) {
		args := anySlice(chunk)
		if _, err := tx.ExecContext(ctx, `UPDATE ha_leases SET interrupted = 1, next_data = ? WHERE job_id IN (`+placeholders(len(args))+`)`,
			append([]any{data}, args...)...); err != nil {
			return nil, err
		}
	}

	return ids, tx.Commit()
}

// applyNextData moves into the record of a job whose lease is
// ending the data it was given while it ran, if any.
func applyNextData(ctx context.Context, tx *sql.Tx, jobID string) error {
	_, err := tx.ExecContext(ctx, `UPDATE ha_jobs SET data = (SELECT next_data FROM ha_leases WHERE job_id = ?)
		WHERE id = ? AND EXISTS (SELECT 1 FROM ha_leases WHERE job_id = ? AND interrupted = 1)`, jobID, jobID, jobID)
	return err
}

func (s *Storage) ReleaseJob(ctx context.Context, jobID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := applyNextData(ctx, tx, jobID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM ha_leases WHERE job_id = ?`, jobID); err != nil {
		return err
	}
	now := time.Now().UnixMilli()
	res, err := tx.ExecContext(ctx, `UPDATE ha_jobs SET status = 'pending', run_at = ?, updated_at = ?
		WHERE id = ? AND status = 'processing'`, now, now, jobID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("job not processing: %s", jobID)
	}
	return tx.Commit()
}

func (s *Storage) UpdatePendingJobData(ctx context.Context, scheduleID string, data []byte) (int, error) {
	res, err := s.db.ExecContext(ctx, `UPDATE ha_jobs SET data = ?, updated_at = ?
		WHERE schedule_id = ? AND status IN ('pending', 'scheduled') AND id NOT IN (SELECT job_id FROM ha_leases)`,
		data, time.Now().UnixMilli(), scheduleID)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	return int(n), err
}

func (s *Storage) FailJob(ctx context.Context, job *domain.Job, failErr error) (storage.FailResult, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return storage.FailResult{}, err
	}

	defer func() { _ = tx.Rollback() }()

	if nextRun, retry := job.Fail(time.Now()); retry {
		// Retried with the data given while it ran, if any.
		if err := applyNextData(ctx, tx, job.ID); err != nil {
			return storage.FailResult{}, err
		}
		_, err = tx.ExecContext(ctx, `DELETE FROM ha_leases WHERE job_id = ?`, job.ID)
		if err != nil {
			return storage.FailResult{}, err
		}

		query := `UPDATE ha_jobs SET status = ?, attempts = ?, run_at = ?,updated_at = ? WHERE id = ?`
		_, err = tx.ExecContext(ctx, query, "pending", job.Attempts, nextRun.UnixMilli(), job.UpdatedAt.UnixMilli(), job.ID)
		if err != nil {
			return storage.FailResult{}, err
		}

		return storage.FailResult{Action: storage.FailActionRetry, NextRunAt: nextRun}, tx.Commit()
	}

	_, err = tx.ExecContext(ctx, `DELETE FROM ha_leases WHERE job_id = ?`, job.ID)
	if err != nil {
		return storage.FailResult{}, err
	}

	// A scheduler-only build has no dead letters: the delivery
	// outbox retries forever (the producer fixes the schedule or
	// cancels it), so an exhausted job stays pending for the
	// next attempt instead of looking for a table that is not
	// there.
	if schedulerOnly {
		_, err = tx.ExecContext(ctx, `UPDATE ha_jobs SET status = 'pending', attempts = 0, updated_at = ? WHERE id = ?`,
			job.UpdatedAt.UnixMilli(), job.ID)
		if err != nil {
			return storage.FailResult{}, err
		}

		return storage.FailResult{Action: storage.FailActionRetry}, tx.Commit()
	}

	_, err = tx.ExecContext(ctx, `UPDATE ha_jobs SET status = ?, attempts = ?, updated_at = ? WHERE id = ?`,
		"dead_letter", job.Attempts, job.UpdatedAt.UnixMilli(), job.ID)
	if err != nil {
		return storage.FailResult{}, err
	}

	// A job dead-lettered again (e.g. after RequeueDLQ, if its
	// entry was left over) replaces its entry, as in the other
	// stores.
	_, err = tx.ExecContext(ctx, `INSERT INTO ha_dead_letters(id, queue, payload, error, failed_at, attempts) VALUES(?,?,?,?,?,?)
		ON CONFLICT(id) DO UPDATE SET queue = excluded.queue, payload = excluded.payload, error = excluded.error,
			failed_at = excluded.failed_at, attempts = excluded.attempts`,
		job.ID, job.Queue, job.Data, failErr.Error(), time.Now().UnixMilli(), job.Attempts)
	if err != nil {
		return storage.FailResult{}, err
	}

	return storage.FailResult{Action: storage.FailActionDeadLetter}, tx.Commit()
}

func (s *Storage) ReadyQueues(ctx context.Context) ([]domain.QueueName, error) {
	rows, err := s.reads.QueryContext(ctx, `SELECT DISTINCT queue FROM ha_jobs WHERE status = 'pending' AND run_at <= ?`, time.Now().UnixMilli())
	if err != nil {
		return nil, err
	}

	defer func() { _ = rows.Close() }()

	var queues []domain.QueueName
	for rows.Next() {
		var q domain.QueueName
		if err := rows.Scan(&q); err != nil {
			return nil, err
		}
		queues = append(queues, q)
	}

	return queues, rows.Err()
}

func (s *Storage) PromoteScheduled(ctx context.Context, now time.Time, limit int) (int, error) {
	// SQLite does not support LIMIT in UPDATE directly.
	// Use a subquery with rowid to apply the limit.
	res, err := s.db.ExecContext(ctx, `UPDATE ha_jobs SET status = 'pending', updated_at = ? WHERE rowid IN (SELECT rowid FROM ha_jobs WHERE status = 'scheduled' AND run_at <= ? ORDER BY run_at LIMIT ?)`, now.UnixMilli(), now.UnixMilli(), limit)
	if err != nil {
		return 0, err
	}

	n, _ := res.RowsAffected()

	return int(n), nil
}

func (s *Storage) RecoverOrphaned(ctx context.Context, before time.Time) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `SELECT l.job_id FROM ha_leases l WHERE l.expires_at <= ?`, before.UnixMilli())
	if err != nil {
		return 0, err
	}

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}

	_ = rows.Close()

	for _, id := range ids {
		if err := applyNextData(ctx, tx, id); err != nil {
			return 0, err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM ha_leases WHERE job_id = ?`, id); err != nil {
			return 0, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE ha_jobs SET status = 'pending', updated_at = ? WHERE id = ?`, before.UnixMilli(), id); err != nil {
			return 0, err
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}

	return len(ids), nil
}

func (s *Storage) SetQueuePaused(ctx context.Context, queue domain.QueueName, paused bool) error {
	var err error
	if paused {
		_, err = s.db.ExecContext(ctx, `INSERT OR IGNORE INTO ha_paused_queues(queue) VALUES(?)`, queue)
	} else {
		_, err = s.db.ExecContext(ctx, `DELETE FROM ha_paused_queues WHERE queue = ?`, queue)
	}
	return err
}

func (s *Storage) PausedQueues(ctx context.Context) ([]domain.QueueName, error) {
	rows, err := s.reads.QueryContext(ctx, `SELECT queue FROM ha_paused_queues`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var result []domain.QueueName
	for rows.Next() {
		var q domain.QueueName
		if err := rows.Scan(&q); err != nil {
			return nil, err
		}
		result = append(result, q)
	}

	return result, rows.Err()
}

func (s *Storage) ListDLQ(ctx context.Context, queue domain.QueueName) ([]storage.DeadLetter, error) {
	var rows *sql.Rows
	var err error
	if queue == "" {
		rows, err = s.reads.QueryContext(ctx, `SELECT id, queue, payload, error, failed_at, attempts FROM ha_dead_letters ORDER BY failed_at DESC`)
	} else {
		rows, err = s.reads.QueryContext(ctx, `SELECT id, queue, payload, error, failed_at, attempts FROM ha_dead_letters WHERE queue = ? ORDER BY failed_at DESC`, queue)
	}

	if err != nil {
		return nil, err
	}

	defer func() { _ = rows.Close() }()

	var result []storage.DeadLetter
	for rows.Next() {
		var dl storage.DeadLetter
		var failedAt int64
		if err := rows.Scan(&dl.ID, &dl.Queue, &dl.Payload, &dl.Error, &failedAt, &dl.Attempts); err != nil {
			return nil, err
		}
		dl.FailedAt = time.UnixMilli(failedAt)
		result = append(result, dl)
	}

	return result, rows.Err()
}

func (s *Storage) RequeueDLQ(ctx context.Context, jobID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	defer func() { _ = tx.Rollback() }()

	var dl storage.DeadLetter
	var failedAt int64
	err = tx.QueryRowContext(ctx, `SELECT id, queue, payload, error, failed_at, attempts FROM ha_dead_letters WHERE id = ?`, jobID).Scan(&dl.ID, &dl.Queue, &dl.Payload, &dl.Error, &failedAt, &dl.Attempts)
	if err != nil {
		return fmt.Errorf("dead letter not found: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM ha_dead_letters WHERE id=?`, jobID); err != nil {
		return err
	}

	now := time.Now()
	// Job may still exist in ha_jobs table (as dead_letter status).
	// Update it back to pending.
	if _, err := tx.ExecContext(ctx, `UPDATE ha_jobs SET status = 'pending',attempts = 0, run_at = ?, updated_at = ? WHERE id = ?`,
		now.UnixMilli(), now.UnixMilli(), dl.ID); err != nil {
		return err
	}

	return tx.Commit()
}

func (s *Storage) NextScheduledAt(ctx context.Context) (time.Time, error) {
	var runAt int64
	err := s.reads.QueryRowContext(ctx, `SELECT run_at FROM ha_jobs WHERE status = 'scheduled' ORDER BY run_at LIMIT 1`).Scan(&runAt)
	if err == sql.ErrNoRows {
		return time.Time{}, nil
	}

	if err != nil {
		return time.Time{}, err
	}

	return time.UnixMilli(runAt), nil
}
