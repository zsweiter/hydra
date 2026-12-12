package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
	"github.com/zsweiter/hydra/storage/internal/codec"
)

const jobColumns = `id, name, queue, data, metadata, run_at, priority, status,
	attempts, max_attempts, backoff_type, backoff_base_ms, backoff_max_ms,
	schedule_id, idempotency_key, group_name, created_at, updated_at`

// qualified prefixes every column of a column list.
func qualified(alias, columns string) string {
	parts := strings.Split(columns, ",")
	for i, p := range parts {
		parts[i] = alias + "." + strings.TrimSpace(p)
	}

	return strings.Join(parts, ", ")
}

const upsertJob = `
	INSERT INTO ha_jobs (` + jobColumns + `)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
	ON CONFLICT (id) DO UPDATE SET
		name = EXCLUDED.name,
		queue = EXCLUDED.queue,
		data = EXCLUDED.data,
		metadata = EXCLUDED.metadata,
		run_at = EXCLUDED.run_at,
		priority = EXCLUDED.priority,
		status = EXCLUDED.status,
		attempts = EXCLUDED.attempts,
		max_attempts = EXCLUDED.max_attempts,
		backoff_type = EXCLUDED.backoff_type,
		backoff_base_ms = EXCLUDED.backoff_base_ms,
		backoff_max_ms = EXCLUDED.backoff_max_ms,
		schedule_id = EXCLUDED.schedule_id,
		idempotency_key = EXCLUDED.idempotency_key,
		group_name = EXCLUDED.group_name,
		updated_at = EXCLUDED.updated_at`

// jobRow stamps job for saving and returns its column values,
// in jobColumns order.
func jobRow(job *domain.Job, now time.Time) []any {
	if job.CreatedAt.IsZero() {
		job.CreatedAt = now
	}
	job.UpdatedAt = now
	job.Status = domain.StatusPending

	status := "pending"
	if job.RunAt.After(now) {
		status = "scheduled"
	}

	return []any{
		job.ID,
		job.Name,
		string(job.Queue),
		job.Data,
		codec.MarshalMap(job.Metadata),
		job.RunAt.UnixMilli(),
		int32(job.Priority),
		status,
		int32(job.Attempts),
		int32(job.MaxAttempts),
		int32(job.Backoff.Type),
		job.Backoff.BaseMs,
		job.Backoff.MaxMs,
		job.ScheduleID,
		job.IdempotencyKey,
		job.Group,
		job.CreatedAt.UnixMilli(),
		job.UpdatedAt.UnixMilli(),
	}
}

// jobArrays holds jobs column by column, typed, for unnest.
type jobArrays struct {
	id, name, queue, metadata, status, idempotency, group []string
	data                                                  [][]byte
	runAt, baseMs, maxMs, createdAt, updatedAt            []int64
	priority, attempts, maxAttempts, backoffType          []int32
	scheduleID                                            []*string

	// claim is the schedule of the claim each job comes with.
	claim []string
}

// add appends a row in jobRow order, of the claim of schedule.
func (a *jobArrays) add(row []any, schedule string) {
	a.claim = append(a.claim, schedule)
	a.id = append(a.id, row[0].(string))
	a.name = append(a.name, row[1].(string))
	a.queue = append(a.queue, row[2].(string))
	a.data = append(a.data, row[3].([]byte))
	a.metadata = append(a.metadata, row[4].(string))
	a.runAt = append(a.runAt, row[5].(int64))
	a.priority = append(a.priority, row[6].(int32))
	a.status = append(a.status, row[7].(string))
	a.attempts = append(a.attempts, row[8].(int32))
	a.maxAttempts = append(a.maxAttempts, row[9].(int32))
	a.backoffType = append(a.backoffType, row[10].(int32))
	a.baseMs = append(a.baseMs, row[11].(int64))
	a.maxMs = append(a.maxMs, row[12].(int64))
	a.scheduleID = append(a.scheduleID, row[13].(*string))
	a.idempotency = append(a.idempotency, row[14].(string))
	a.group = append(a.group, row[15].(string))
	a.createdAt = append(a.createdAt, row[16].(int64))
	a.updatedAt = append(a.updatedAt, row[17].(int64))
}

// args returns the arrays in jobColumns order, then the claims.
// Empty arrays are
// sent as such, not NULL, so unnest yields no rows.
func (a *jobArrays) args() []any {
	return []any{
		nonNil(a.id), nonNil(a.name), nonNil(a.queue), nonNil(a.data), nonNil(a.metadata),
		nonNil(a.runAt), nonNil(a.priority), nonNil(a.status), nonNil(a.attempts), nonNil(a.maxAttempts),
		nonNil(a.backoffType), nonNil(a.baseMs), nonNil(a.maxMs), nonNil(a.scheduleID), nonNil(a.idempotency),
		nonNil(a.group), nonNil(a.createdAt), nonNil(a.updatedAt), nonNil(a.claim),
	}
}

func nonNil[T any](v []T) []T {
	if v == nil {
		return []T{}
	}
	return v
}

func (s *Storage) SaveJob(ctx context.Context, job *domain.Job) error {
	_, err := s.pool.Exec(ctx, upsertJob, jobRow(job, time.Now())...)
	return err
}

func (s *Storage) RemoveJob(ctx context.Context, queue domain.QueueName, jobID string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM ha_jobs WHERE id = $1 AND queue = $2 AND status NOT IN ('processing', 'completed')`, jobID, string(queue))
	if err != nil {
		return err
	}

	if tag.RowsAffected() > 0 {
		return nil
	}

	var one int
	err = s.pool.QueryRow(ctx, `SELECT 1 FROM ha_jobs WHERE id = $1 AND queue = $2`, jobID, string(queue)).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: %s", storage.ErrJobNotFound, jobID)
	}

	if err != nil {
		return err
	}

	return fmt.Errorf("%w: %s", storage.ErrJobNotRemovable, jobID)
}

func scanJob(row pgx.Row) (*domain.Job, error) {
	job := &domain.Job{}
	var queue, meta, statusStr string
	var runAt, createdAt, updatedAt int64
	var backoffType int

	if err := row.Scan(
		&job.ID, &job.Name, &queue, &job.Data, &meta, &runAt, &job.Priority, &statusStr,
		&job.Attempts, &job.MaxAttempts, &backoffType, &job.Backoff.BaseMs, &job.Backoff.MaxMs,
		&job.ScheduleID, &job.IdempotencyKey, &job.Group, &createdAt, &updatedAt,
	); err != nil {
		return nil, err
	}

	job.Queue = domain.QueueName(queue)
	job.Status = domain.ParseJobStatus(statusStr)
	job.Backoff.Type = domain.BackoffType(backoffType)
	job.RunAt = time.UnixMilli(runAt)
	job.CreatedAt = time.UnixMilli(createdAt)
	job.UpdatedAt = time.UnixMilli(updatedAt)
	job.Metadata = codec.UnmarshalMap(meta)
	return job, nil
}

func collectJobs(out *[]*domain.Job) func(pgx.Rows) error {
	return func(rows pgx.Rows) error {
		for rows.Next() {
			job, err := scanJob(rows)
			if err != nil {
				return err
			}
			*out = append(*out, job)
		}
		return nil
	}
}

// jobStatuses maps statuses to their stored text; pending
// also matches 'scheduled' (pending, not yet due).
func jobStatuses(statuses []domain.JobStatus) []string {
	var out []string
	for _, st := range statuses {
		out = append(out, st.String())
		if st == domain.StatusPending {
			out = append(out, "scheduled")
		}
	}

	return out
}

// ListJobs selects by schedule, group or both; each condition
// is added only when set, so its index applies.
func (s *Storage) ListJobs(ctx context.Context, q storage.JobQuery) ([]*domain.Job, error) {
	if q.ScheduleID == "" && q.Group == "" {
		return nil, nil
	}

	before := q.Before
	if before.IsZero() {
		before = time.Now().Add(time.Millisecond)
	}

	args := []any{before.UnixMilli(), jobStatuses(q.Statuses), limitOrAll(q.Limit)}
	var where string
	if q.ScheduleID != "" {
		args = append(args, q.ScheduleID)
		where += fmt.Sprintf(` AND schedule_id = $%d`, len(args))
	}
	if q.Group != "" {
		args = append(args, q.Group)
		where += fmt.Sprintf(` AND group_name = $%d AND group_name <> ''`, len(args))
	}

	var jobs []*domain.Job
	err := s.query(ctx, false, collectJobs(&jobs), `SELECT `+jobColumns+` FROM ha_jobs
		WHERE updated_at < $1 AND ($2::text[] IS NULL OR status = ANY($2))`+where+`
		ORDER BY updated_at DESC LIMIT $3`,
		args...)
	return jobs, err
}

// GroupJobCounts counts a group's jobs by status, folding the
// stored texts into domain statuses ('scheduled' is pending).
func (s *Storage) GroupJobCounts(ctx context.Context, group string) (map[domain.JobStatus]int64, error) {
	counts := map[domain.JobStatus]int64{}
	if group == "" {
		return counts, nil
	}

	err := s.query(ctx, false, func(rows pgx.Rows) error {
		for rows.Next() {
			var status string
			var n int64
			if err := rows.Scan(&status, &n); err != nil {
				return err
			}
			counts[domain.ParseJobStatus(status)] += n
		}
		return nil
	}, `SELECT status, COUNT(*) FROM ha_jobs
		WHERE group_name = $1 AND group_name <> ''
		GROUP BY status`, group)
	return counts, err
}

// claimJobs leases jobs in one statement: pick them (skipping
// rows other instances hold), mark them processing and insert
// their leases.
var claimJobs = `
	WITH picked AS (
		SELECT id FROM ha_jobs
		WHERE queue = $1 AND status = 'pending'
		ORDER BY run_at, priority
		LIMIT $2
		FOR UPDATE SKIP LOCKED
	), claimed AS (
		UPDATE ha_jobs j SET status = 'processing', updated_at = $3
		FROM picked WHERE j.id = picked.id
		RETURNING ` + qualified("j", jobColumns) + `
	), leased AS (
		INSERT INTO ha_leases(job_id, worker_id, expires_at)
		SELECT id, $4, $5 FROM claimed
		ON CONFLICT (job_id) DO UPDATE SET worker_id = EXCLUDED.worker_id, expires_at = EXCLUDED.expires_at,
			interrupted = false, next_data = NULL
	)
	SELECT ` + jobColumns + ` FROM claimed`

func (s *Storage) ClaimJobs(ctx context.Context, queue domain.QueueName, workerID string, n int, ttl time.Duration) ([]storage.LeasedJob, error) {
	now := time.Now()
	var jobs []*domain.Job
	err := s.query(ctx, true, collectJobs(&jobs), claimJobs,
		string(queue), n, now.UnixMilli(), workerID, now.Add(ttl).UnixMilli())
	if err != nil || len(jobs) == 0 {
		return nil, err
	}

	// RETURNING does not keep the subquery's order.
	slices.SortFunc(jobs, func(a, b *domain.Job) int {
		if c := a.RunAt.Compare(b.RunAt); c != 0 {
			return c
		}
		return a.Priority - b.Priority
	})

	result := make([]storage.LeasedJob, len(jobs))
	for i, job := range jobs {
		result[i] = storage.LeasedJob{Job: job}
	}

	return result, nil
}

func (s *Storage) AckJobs(ctx context.Context, jobIDs []string) error {
	if len(jobIDs) == 0 {
		return nil
	}
	_, err := s.exec(ctx, true, `
		WITH released AS (DELETE FROM ha_leases WHERE job_id = ANY($1))
		UPDATE ha_jobs SET status = 'completed', updated_at = $2 WHERE id = ANY($1)`,
		jobIDs, time.Now().UnixMilli())
	return err
}

func (s *Storage) ExtendLease(ctx context.Context, jobID string, ttl time.Duration) error {
	var interrupted bool
	err := s.pool.QueryRow(ctx, `UPDATE ha_leases SET expires_at = $1 WHERE job_id = $2 RETURNING interrupted`,
		time.Now().Add(ttl).UnixMilli(), jobID).Scan(&interrupted)
	if errors.Is(err, pgx.ErrNoRows) {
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
	// The record keeps the data the job runs with; the lease the
	// new one, dropped if it is back to the former.
	var ids []string
	err := s.query(ctx, false, func(rows pgx.Rows) error {
		var err error
		ids, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	}, `
		WITH target AS (
			SELECT j.id, j.data IS NOT DISTINCT FROM $2::bytea AS same
			FROM ha_jobs j JOIN ha_leases l ON l.job_id = j.id
			WHERE j.schedule_id = $1 AND j.status = 'processing' AND (l.interrupted OR j.data IS DISTINCT FROM $2::bytea)
			FOR UPDATE OF l
		), marked AS (
			UPDATE ha_leases l SET interrupted = NOT t.same, next_data = CASE WHEN t.same THEN NULL ELSE $2::bytea END
			FROM target t WHERE l.job_id = t.id
			RETURNING l.job_id, l.interrupted
		)
		SELECT job_id FROM marked WHERE interrupted`,
		scheduleID, data)
	return ids, err
}

// nextData is the data column of a job leaving its lease: the
// data given while it ran, if any (released holds the lease row
// deleted).
const nextData = `data = CASE WHEN (SELECT interrupted FROM released) THEN (SELECT next_data FROM released) ELSE data END`

func (s *Storage) ReleaseJob(ctx context.Context, jobID string) error {
	now := time.Now().UnixMilli()
	tag, err := s.exec(ctx, false, `
		WITH released AS (DELETE FROM ha_leases WHERE job_id = $1 RETURNING interrupted, next_data)
		UPDATE ha_jobs SET status = 'pending', run_at = $2, updated_at = $2, `+nextData+`
		WHERE id = $1 AND status = 'processing'`,
		jobID, now)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("job not processing: %s", jobID)
	}
	return nil
}

func (s *Storage) UpdatePendingJobData(ctx context.Context, scheduleID string, data []byte) (int, error) {
	// Row locks make the status check atomic with ClaimJobs.
	tag, err := s.exec(ctx, false, `UPDATE ha_jobs SET data = $1, updated_at = $2
		WHERE schedule_id = $3 AND status IN ('pending', 'scheduled')
		AND NOT EXISTS (SELECT 1 FROM ha_leases l WHERE l.job_id = ha_jobs.id)`,
		data, time.Now().UnixMilli(), scheduleID)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

func (s *Storage) FailJob(ctx context.Context, job *domain.Job, failErr error) (storage.FailResult, error) {
	now := time.Now()
	if nextRun, retry := job.Fail(now); retry {
		// A retry lost to a database crash leaves the lease,
		// which expires and recovers the job: relaxed is safe.
		if _, err := s.exec(ctx, true, `
			WITH released AS (DELETE FROM ha_leases WHERE job_id = $4 RETURNING interrupted, next_data)
			UPDATE ha_jobs SET status = 'pending', attempts = $1, run_at = $2, updated_at = $3, `+nextData+`
			WHERE id = $4`,
			job.Attempts, nextRun.UnixMilli(), now.UnixMilli(), job.ID); err != nil {
			return storage.FailResult{}, err
		}
		return storage.FailResult{Action: storage.FailActionRetry, NextRunAt: nextRun}, nil
	}

	// A scheduler-only build has no dead letters: the delivery
	// outbox retries forever (the producer fixes the schedule or
	// cancels it), so an exhausted job goes back to pending for
	// the next attempt instead of looking for a table that is
	// not there.
	if schedulerOnly {
		if _, err := s.pool.Exec(ctx, `
			WITH released AS (DELETE FROM ha_leases WHERE job_id = $2)
			UPDATE ha_jobs SET status = 'pending', attempts = 0, updated_at = $1 WHERE id = $2`,
			now.UnixMilli(), job.ID); err != nil {
			return storage.FailResult{}, err
		}
		return storage.FailResult{Action: storage.FailActionRetry}, nil
	}

	if _, err := s.pool.Exec(ctx, `
		WITH released AS (DELETE FROM ha_leases WHERE job_id = $1),
		dead AS (UPDATE ha_jobs SET status = 'dead_letter', attempts = $2, updated_at = $3 WHERE id = $1)
		INSERT INTO ha_dead_letters(id, queue, payload, error, failed_at, attempts)
		VALUES ($1, $4, $5, $6, $3, $2)
		ON CONFLICT (id) DO UPDATE SET queue = EXCLUDED.queue, payload = EXCLUDED.payload, error = EXCLUDED.error,
			failed_at = EXCLUDED.failed_at, attempts = EXCLUDED.attempts`,
		job.ID, job.Attempts, now.UnixMilli(), string(job.Queue), job.Data, failErr.Error()); err != nil {
		return storage.FailResult{}, err
	}

	return storage.FailResult{Action: storage.FailActionDeadLetter}, nil
}

func (s *Storage) ReadyQueues(ctx context.Context) ([]domain.QueueName, error) {
	var queues []domain.QueueName
	err := s.query(ctx, false, collectQueues(&queues),
		`SELECT DISTINCT queue FROM ha_jobs WHERE status = 'pending' AND run_at <= $1`, time.Now().UnixMilli())
	return queues, err
}

func collectQueues(out *[]domain.QueueName) func(pgx.Rows) error {
	return func(rows pgx.Rows) error {
		for rows.Next() {
			var q string
			if err := rows.Scan(&q); err != nil {
				return err
			}
			*out = append(*out, domain.QueueName(q))
		}
		return nil
	}
}

func (s *Storage) PromoteScheduled(ctx context.Context, now time.Time, limit int) (int, error) {
	tag, err := s.exec(ctx, true, `
		UPDATE ha_jobs SET status = 'pending', updated_at = $1
		WHERE id IN (
			SELECT id FROM ha_jobs
			WHERE status = 'scheduled' AND run_at <= $1
			ORDER BY run_at
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)`, now.UnixMilli(), limit)
	if err != nil {
		return 0, err
	}

	return int(tag.RowsAffected()), nil
}

func (s *Storage) RecoverOrphaned(ctx context.Context, before time.Time) (int, error) {
	tag, err := s.exec(ctx, true, `
		WITH expired AS (
			DELETE FROM ha_leases WHERE expires_at <= $1 RETURNING job_id, interrupted, next_data
		)
		UPDATE ha_jobs j SET status = 'pending', updated_at = $1,
			data = CASE WHEN e.interrupted THEN e.next_data ELSE j.data END
		FROM expired e WHERE j.id = e.job_id`, before.UnixMilli())
	if err != nil {
		return 0, err
	}

	return int(tag.RowsAffected()), nil
}

func (s *Storage) SetQueuePaused(ctx context.Context, queue domain.QueueName, paused bool) error {
	var err error
	if paused {
		_, err = s.pool.Exec(ctx, `INSERT INTO ha_paused_queues(queue) VALUES ($1) ON CONFLICT DO NOTHING`, string(queue))
	} else {
		_, err = s.pool.Exec(ctx, `DELETE FROM ha_paused_queues WHERE queue = $1`, string(queue))
	}

	return err
}

func (s *Storage) PausedQueues(ctx context.Context) ([]domain.QueueName, error) {
	var queues []domain.QueueName
	err := s.query(ctx, false, collectQueues(&queues), `SELECT queue FROM ha_paused_queues`)
	return queues, err
}

func (s *Storage) ListDLQ(ctx context.Context, queue domain.QueueName) ([]storage.DeadLetter, error) {
	var result []storage.DeadLetter
	err := s.query(ctx, false, func(rows pgx.Rows) error {
		for rows.Next() {
			var dl storage.DeadLetter
			var q string
			var failedAt int64
			if err := rows.Scan(&dl.ID, &q, &dl.Payload, &dl.Error, &failedAt, &dl.Attempts); err != nil {
				return err
			}
			dl.Queue = domain.QueueName(q)
			dl.FailedAt = time.UnixMilli(failedAt)
			result = append(result, dl)
		}
		return nil
	}, `SELECT id, queue, payload, error, failed_at, attempts FROM ha_dead_letters
		WHERE $1 = '' OR queue = $1 ORDER BY failed_at DESC`, string(queue))
	return result, err
}

func (s *Storage) RequeueDLQ(ctx context.Context, jobID string) error {
	// The job row is kept as dead_letter; put it back as ready.
	tag, err := s.pool.Exec(ctx, `
		WITH requeued AS (DELETE FROM ha_dead_letters WHERE id = $1 RETURNING id)
		UPDATE ha_jobs SET status = 'pending', attempts = 0, run_at = $2, updated_at = $2
		WHERE id IN (SELECT id FROM requeued)`, jobID, time.Now().UnixMilli())
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("dead letter not found: %s", jobID)
	}
	return nil
}

func (s *Storage) NextScheduledAt(ctx context.Context) (time.Time, error) {
	var runAt int64
	err := s.pool.QueryRow(ctx, `SELECT run_at FROM ha_jobs WHERE status = 'scheduled' ORDER BY run_at LIMIT 1`).Scan(&runAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	return time.UnixMilli(runAt), nil
}
