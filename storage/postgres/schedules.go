package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
	"github.com/zsweiter/hydra/storage/internal/codec"
)

const scheduleColumns = `id, name, queue, data, metadata, group_name,
	rule_type, rule_expression, rule_interval_ms, rule_interval_nanos,
	start_at, end_at, timezone, rule_offset_nanos,
	status, misfire_policy, last_run_at, next_run_at,
	priority, max_jobs, generated_jobs, version, created_at, updated_at`

// lightColumns are scheduleColumns without the payload (data,
// metadata), for the scheduler's window loads. The group stays:
// the scheduler stamps it on the jobs it builds from them.
const lightColumns = `id, name, queue, NULL::bytea, NULL::text, group_name,
	rule_type, rule_expression, rule_interval_ms, rule_interval_nanos,
	start_at, end_at, timezone, rule_offset_nanos,
	status, misfire_policy, last_run_at, next_run_at,
	priority, max_jobs, generated_jobs, version, created_at, updated_at`

func scanSchedule(row pgx.Row) (*domain.JobSchedule, error) {
	sch := &domain.JobSchedule{}
	var queue, ruleType string
	var meta *string
	var startAt, endAt, lastRun, nextRun *int64
	var offsetNanos int64
	var statusInt, misfireInt int
	var createdAtMillis, updatedAtMillis int64

	if err := row.Scan(
		&sch.ID, &sch.Name, &queue, &sch.Data, &meta, &sch.Group,
		&ruleType, &sch.Rule.Expression, &sch.Rule.IntervalMs, &sch.Rule.IntervalNanos,
		&startAt, &endAt, &sch.Rule.Timezone, &offsetNanos,
		&statusInt, &misfireInt, &lastRun, &nextRun,
		&sch.Priority, &sch.MaxJobs, &sch.GeneratedJobs, &sch.Version,
		&createdAtMillis, &updatedAtMillis,
	); err != nil {
		return nil, err
	}

	sch.Queue = domain.QueueName(queue)
	sch.Rule.Type = domain.ScheduleType(ruleType)
	if meta != nil {
		sch.Metadata = codec.UnmarshalMap(*meta)
	}
	sch.Rule.Offset = time.Duration(offsetNanos)
	sch.Rule.StartAt = optTime(startAt)
	sch.Rule.EndAt = optTime(endAt)
	sch.Status = domain.ScheduleStatus(statusInt)
	sch.MisfirePolicy = domain.MisfirePolicy(misfireInt)
	sch.LastRunAt = optTime(lastRun)
	sch.NextRunAt = optTime(nextRun)
	sch.CreatedAt = time.UnixMilli(createdAtMillis)
	sch.UpdatedAt = time.UnixMilli(updatedAtMillis)
	return sch, nil
}

func (s *Storage) querySchedules(ctx context.Context, columns, where string, args ...any) ([]*domain.JobSchedule, error) {
	return s.selectSchedules(ctx, `SELECT `+columns+` FROM ha_schedules `+where, args...)
}

// selectSchedules runs sql, which selects scheduleColumns or
// lightColumns, and scans its rows.
func (s *Storage) selectSchedules(ctx context.Context, sql string, args ...any) ([]*domain.JobSchedule, error) {
	var result []*domain.JobSchedule
	err := s.query(ctx, false, func(rows pgx.Rows) error {
		for rows.Next() {
			sch, err := scanSchedule(rows)
			if err != nil {
				return err
			}
			result = append(result, sch)
		}
		return nil
	}, sql, args...)
	return result, err
}

func (s *Storage) SaveSchedule(ctx context.Context, schedule *domain.JobSchedule) error {
	return storage.SaveOne(ctx, s, schedule)
}

// upsertSchedule writes a schedule unless the stored one has a
// version at least as new: the WHERE of the upsert makes that
// a no-op, detected through the affected row count.
const upsertSchedule = `INSERT INTO ha_schedules(` + scheduleColumns + `, shard)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25)
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name,
			queue = EXCLUDED.queue,
			data = EXCLUDED.data,
			metadata = EXCLUDED.metadata,
			group_name = EXCLUDED.group_name,
			rule_type = EXCLUDED.rule_type,
			rule_expression = EXCLUDED.rule_expression,
			rule_interval_ms = EXCLUDED.rule_interval_ms,
			rule_interval_nanos = EXCLUDED.rule_interval_nanos,
			start_at = EXCLUDED.start_at,
			end_at = EXCLUDED.end_at,
			timezone = EXCLUDED.timezone,
			rule_offset_nanos = EXCLUDED.rule_offset_nanos,
			status = EXCLUDED.status,
			misfire_policy = EXCLUDED.misfire_policy,
			last_run_at = EXCLUDED.last_run_at,
			next_run_at = EXCLUDED.next_run_at,
			priority = EXCLUDED.priority,
			max_jobs = EXCLUDED.max_jobs,
			generated_jobs = EXCLUDED.generated_jobs,
			version = EXCLUDED.version,
			updated_at = EXCLUDED.updated_at
		WHERE EXCLUDED.version = 0 OR EXCLUDED.version > ha_schedules.version`

// scheduleArgs stamps schedule for saving and returns the
// values of upsertSchedule.
func scheduleArgs(schedule *domain.JobSchedule, now int64) []any {
	if schedule.CreatedAt.IsZero() {
		schedule.CreatedAt = time.UnixMilli(now)
	}
	schedule.UpdatedAt = time.UnixMilli(now)

	return []any{
		schedule.ID,
		schedule.Name,
		string(schedule.Queue),
		schedule.Data,
		codec.MarshalMap(schedule.Metadata),
		schedule.Group,
		string(schedule.Rule.Type),
		schedule.Rule.Expression,
		schedule.Rule.IntervalMs,
		schedule.Rule.IntervalNanos,
		optMillis(schedule.Rule.StartAt),
		optMillis(schedule.Rule.EndAt),
		schedule.Rule.Timezone,
		int64(schedule.Rule.Offset),
		int32(schedule.Status),
		int32(schedule.MisfirePolicy),
		optMillis(schedule.LastRunAt),
		optMillis(schedule.NextRunAt),
		int32(schedule.Priority),
		int32(schedule.MaxJobs),
		int32(schedule.GeneratedJobs),
		schedule.Version,
		schedule.CreatedAt.UnixMilli(),
		schedule.UpdatedAt.UnixMilli(),
		int32(domain.ScheduleShard(schedule.ID)),
	}
}

// SaveSchedules writes the batch in one transaction, sent in
// one round trip.
func (s *Storage) SaveSchedules(ctx context.Context, schedules []*domain.JobSchedule) ([]error, error) {
	errs := make([]error, len(schedules))
	if len(schedules) == 0 {
		return errs, nil
	}

	now := time.Now().UnixMilli()
	b := &pgx.Batch{}
	b.Queue(`BEGIN`)
	for _, schedule := range schedules {
		b.Queue(upsertSchedule, scheduleArgs(schedule, now)...)
	}
	b.Queue(`COMMIT`)
	br := s.pool.SendBatch(ctx, b)
	defer func() { _ = br.Close() }()

	if _, err := br.Exec(); err != nil {
		return nil, err
	}
	for i := range schedules {
		tag, err := br.Exec()
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() == 0 {
			errs[i] = storage.ErrStaleVersion
		}
	}
	if _, err := br.Exec(); err != nil {
		return nil, err
	}

	return errs, br.Close()
}

// lockSchedules locks the claimed schedules in ID order first,
// so batches of instances claiming overlapping schedules
// queue up instead of deadlocking.
const lockSchedules = `SELECT id FROM ha_schedules WHERE id = ANY($1) ORDER BY id FOR UPDATE`

// claimOccurrences claims a batch in one statement: each claim
// moves its schedule's NextRunAt if it still is the expected
// one, and the jobs of the claims that succeeded are inserted.
var claimOccurrences = fmt.Sprintf(`
	WITH c AS (
		SELECT * FROM unnest($1::text[], $2::bigint[], $3::bigint[], $4::int[]) AS c(id, expected, next, generated)
	), claimed AS (
		UPDATE ha_schedules s SET
			next_run_at = c.next,
			last_run_at = $5,
			generated_jobs = s.generated_jobs + c.generated,
			status = CASE
				WHEN c.next IS NULL OR (s.max_jobs > 0 AND s.generated_jobs + c.generated >= s.max_jobs) THEN %[1]d
				ELSE s.status
			END,
			updated_at = CASE
				WHEN c.next IS NULL OR (s.max_jobs > 0 AND s.generated_jobs + c.generated >= s.max_jobs) THEN $5
				ELSE s.updated_at
			END
		FROM c
		WHERE s.id = c.id AND s.status = %[2]d AND (s.next_run_at = c.expected OR s.next_run_at IS NULL)
		RETURNING s.id
	), jobs AS (
		INSERT INTO ha_jobs (`+jobColumns+`)
		SELECT `+jobColumns+` FROM unnest(
			$6::text[], $7::text[], $8::text[], $9::bytea[], $10::text[], $11::bigint[], $12::int[], $13::text[],
			$14::int[], $15::int[], $16::int[], $17::bigint[], $18::bigint[], $19::text[], $20::text[],
			$21::text[], $22::bigint[], $23::bigint[], $24::text[]
		) AS j(`+jobColumns+`, claim)
		WHERE j.claim IN (SELECT id FROM claimed)
		ON CONFLICT (id) DO NOTHING
	)
	SELECT id FROM claimed`, int(domain.ScheduleFinished), int(domain.ScheduleActive))

// ClaimOccurrences claims a batch in one round trip: the lock,
// the claims and their jobs go in one transaction, one batch.
// Under READ COMMITTED a claim racing another instance's waits
// for the row lock, then re-checks NextRunAt against the
// committed value, so only one of them wins.
func (s *Storage) ClaimOccurrences(ctx context.Context, claims []storage.Claim) ([]bool, error) {
	result := make([]bool, len(claims))
	if len(claims) == 0 {
		return result, nil
	}

	now := time.Now()
	ids := make([]string, len(claims))
	expected := make([]int64, len(claims))
	next := make([]*int64, len(claims))
	generated := make([]int32, len(claims))
	var jobs jobArrays
	for i, c := range claims {
		ids[i] = c.ScheduleID
		expected[i] = c.Expected.UnixMilli()
		if !c.Next.IsZero() {
			ms := c.Next.UnixMilli()
			next[i] = &ms
		}
		generated[i] = int32(c.Generated)
		for _, job := range c.Jobs {
			jobs.add(jobRow(job, now), c.ScheduleID)
		}
	}

	args := append([]any{ids, expected, next, generated, now.UnixMilli()}, jobs.args()...)

	b := &pgx.Batch{}
	b.Queue(`BEGIN`)
	b.Queue(lockSchedules, ids)
	b.Queue(claimOccurrences, args...)
	b.Queue(`COMMIT`)
	br := s.pool.SendBatch(ctx, b)
	defer func() { _ = br.Close() }()

	for range 2 {
		if _, err := br.Exec(); err != nil {
			return nil, err
		}
	}
	won := make(map[string]bool, len(claims))
	err := scanAll(br, func(rows pgx.Rows) error {
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return err
			}
			won[id] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if _, err := br.Exec(); err != nil {
		return nil, err
	}
	if err := br.Close(); err != nil {
		return nil, err
	}

	for i, c := range claims {
		result[i] = won[c.ScheduleID]
	}
	return result, nil
}

func (s *Storage) RemoveSchedule(ctx context.Context, scheduleID string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM ha_schedules WHERE id = $1`, scheduleID)
	return err
}

// RemoveSchedules removes several schedules in one statement
// (see storage.ScheduleBatchRemover). Missing IDs are ignored.
func (s *Storage) RemoveSchedules(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx, `DELETE FROM ha_schedules WHERE id = ANY($1)`, ids)
	return err
}

// LoadDueSchedules builds its SQL per filter shape, so every
// condition on next_run_at is a range the partial window index
// can seek to and stop at. An optional filter written as
// "($n IS NULL OR next_run_at > $n)", or "next_run_at IS NULL
// OR next_run_at <= $1", is only a Filter: the whole active set
// would be scanned on every window load, and pgx's statement
// cache makes PostgreSQL settle on a generic plan after five
// executions anyway.
//
// status is a literal so the partial indexes apply. An unset
// NextRunAt is due now, hence NULLS FIRST (as the index).
func (s *Storage) LoadDueSchedules(ctx context.Context, q storage.DueQuery) ([]*domain.JobSchedule, error) {
	// $1 before, $2 limit, then the optional filters.
	args := []any{q.Before.UnixMilli(), limitOrAll(q.Limit)}
	arg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}

	var filters string
	if q.Shards != nil {
		shards := make([]int32, len(q.Shards))
		for i, sh := range q.Shards {
			shards[i] = int32(sh)
		}
		filters += ` AND shard = ANY(` + arg(shards) + `)`
	}

	head := fmt.Sprintf(`SELECT %s FROM ha_schedules WHERE status = %d`, lightColumns, int(domain.ScheduleActive))
	const order = ` ORDER BY next_run_at NULLS FIRST, id LIMIT $2`

	var sql string
	switch {
	case !q.ChangedSince.IsZero():
		// A sync: few rows changed, so idx_schedules_changed
		// should drive, which a generic plan (with no idea how
		// selective updated_at > $n is) does not choose. An
		// unnamed statement is planned for its actual values.
		filters += ` AND updated_at > ` + arg(q.ChangedSince.UnixMilli())
		if !q.After.IsZero() {
			filters += ` AND next_run_at > ` + arg(q.After.UnixMilli())
		}
		sql = head + ` AND (next_run_at IS NULL OR next_run_at <= $1)` + filters + order
		args = append([]any{pgx.QueryExecModeCacheDescribe}, args...)
	case !q.After.IsZero():
		// Extending the window: unset NextRunAt is left out.
		sql = head + ` AND next_run_at > ` + arg(q.After.UnixMilli()) + ` AND next_run_at <= $1` + filters + order
	default:
		// Unset NextRunAt (rare) first, then the range; both
		// come sorted, so the merge stops at the limit.
		sql = `(` + head + ` AND next_run_at IS NULL` + filters + `) UNION ALL (` +
			head + ` AND next_run_at <= $1` + filters + order + `)` + order
	}

	return s.selectSchedules(ctx, sql, args...)
}

func (s *Storage) LoadSchedules(ctx context.Context, ids []string) ([]*domain.JobSchedule, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	return s.querySchedules(ctx, scheduleColumns, `WHERE id = ANY($1)`, ids)
}

// LoadSchedulesLight is LoadSchedules without Data and Metadata
// (see storage.LightScheduleLoader).
func (s *Storage) LoadSchedulesLight(ctx context.Context, ids []string) ([]*domain.JobSchedule, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	return s.querySchedules(ctx, lightColumns, `WHERE id = ANY($1)`, ids)
}

func (s *Storage) LoadSchedule(ctx context.Context, scheduleID string) (*domain.JobSchedule, error) {
	sch, err := scanSchedule(s.pool.QueryRow(ctx, `SELECT `+scheduleColumns+` FROM ha_schedules WHERE id = $1`, scheduleID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s", storage.ErrScheduleNotFound, scheduleID)
	}

	if err != nil {
		return nil, fmt.Errorf("load schedule: %w", err)
	}

	return sch, nil
}

func (s *Storage) ListSchedules(ctx context.Context, q storage.ScheduleQuery) ([]*domain.JobSchedule, error) {
	var statuses []int32
	for _, st := range q.Statuses {
		statuses = append(statuses, int32(st))
	}

	// The group condition is added only when set, spelled so
	// the partial group index applies to any plan.
	var group string
	args := []any{statuses, string(q.Queue), limitOrAll(q.Limit), q.Offset}
	if q.Group != "" {
		args = append(args, q.Group)
		group = ` AND group_name = $5 AND group_name <> ''`
	}

	return s.querySchedules(ctx, scheduleColumns, `
		WHERE ($1::int[] IS NULL OR status = ANY($1)) AND ($2 = '' OR queue = $2)`+group+`
		ORDER BY updated_at DESC, id
		LIMIT $3 OFFSET $4`,
		args...)
}

// GroupMembers pages through a group's schedule IDs in byte
// order (COLLATE "C", as Go compares strings), on the partial
// group index. The empty group (no group) has no members.
func (s *Storage) GroupMembers(ctx context.Context, q storage.MemberQuery) ([]string, error) {
	if q.Group == "" {
		return nil, nil
	}

	var statuses []int32
	for _, st := range q.Statuses {
		statuses = append(statuses, int32(st))
	}

	var ids []string
	err := s.query(ctx, false, func(rows pgx.Rows) error {
		var err error
		ids, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	}, `SELECT id FROM ha_schedules
		WHERE group_name = $1 AND group_name <> '' AND id COLLATE "C" > $2
		AND ($3::int[] IS NULL OR status = ANY($3))
		ORDER BY id COLLATE "C"
		LIMIT $4`,
		q.Group, q.After, statuses, limitOrAll(q.Limit))
	return ids, err
}

// GroupScheduleCounts counts a group's schedules by status.
func (s *Storage) GroupScheduleCounts(ctx context.Context, group string) (map[domain.ScheduleStatus]int64, error) {
	counts := map[domain.ScheduleStatus]int64{}
	if group == "" {
		return counts, nil
	}

	err := s.query(ctx, false, func(rows pgx.Rows) error {
		for rows.Next() {
			var status int32
			var n int64
			if err := rows.Scan(&status, &n); err != nil {
				return err
			}
			counts[domain.ScheduleStatus(status)] = n
		}
		return nil
	}, `SELECT status, COUNT(*) FROM ha_schedules
		WHERE group_name = $1 AND group_name <> ''
		GROUP BY status`, group)
	return counts, err
}

func (s *Storage) UpdateScheduleStatus(ctx context.Context, scheduleID string, status domain.ScheduleStatus) error {
	_, err := s.pool.Exec(ctx, `UPDATE ha_schedules SET status = $1, updated_at = $2 WHERE id = $3`,
		int32(status), time.Now().UnixMilli(), scheduleID)
	return err
}
