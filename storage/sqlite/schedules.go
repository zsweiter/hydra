package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	_ "github.com/mattn/go-sqlite3"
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
// metadata), for the scheduler's window loads. The group
// stays: the jobs built from them carry it.
const lightColumns = `id, name, queue, NULL, NULL, group_name,
	rule_type, rule_expression, rule_interval_ms, rule_interval_nanos,
	start_at, end_at, timezone, rule_offset_nanos,
	status, misfire_policy, last_run_at, next_run_at,
	priority, max_jobs, generated_jobs, version, created_at, updated_at`

// scanner is satisfied by *sql.Row and *sql.Rows.
type scanner interface {
	Scan(dest ...any) error
}

func scanSchedule(row scanner) (*domain.JobSchedule, error) {
	sch := &domain.JobSchedule{}
	var meta sql.NullString
	var startAt, endAt, lastRun, nextRun sql.NullInt64
	var offsetNanos int64
	var statusInt, misfireInt int
	var createdAtMillis, updatedAtMillis int64

	if err := row.Scan(
		&sch.ID, &sch.Name, &sch.Queue, &sch.Data, &meta, &sch.Group,
		&sch.Rule.Type, &sch.Rule.Expression, &sch.Rule.IntervalMs, &sch.Rule.IntervalNanos,
		&startAt, &endAt, &sch.Rule.Timezone, &offsetNanos,
		&statusInt, &misfireInt, &lastRun, &nextRun,
		&sch.Priority, &sch.MaxJobs, &sch.GeneratedJobs, &sch.Version,
		&createdAtMillis, &updatedAtMillis,
	); err != nil {
		return nil, err
	}

	if meta.Valid {
		sch.Metadata = codec.UnmarshalMap(meta.String)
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

func (s *Storage) querySchedules(ctx context.Context, where string, args ...any) ([]*domain.JobSchedule, error) {
	return s.selectSchedules(ctx, scheduleColumns, where, args...)
}

func (s *Storage) selectSchedules(ctx context.Context, columns, where string, args ...any) ([]*domain.JobSchedule, error) {
	return s.selectSchedulesSQL(ctx, `SELECT `+columns+` FROM ha_schedules `+where, args...)
}

// selectSchedulesSQL runs query, which selects scheduleColumns
// or lightColumns, and scans its rows.
func (s *Storage) selectSchedulesSQL(ctx context.Context, query string, args ...any) ([]*domain.JobSchedule, error) {
	rows, err := s.reads.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var result []*domain.JobSchedule
	for rows.Next() {
		sch, err := scanSchedule(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, sch)
	}
	return result, rows.Err()
}

func (s *Storage) SaveSchedule(ctx context.Context, schedule *domain.JobSchedule) error {
	return storage.SaveOne(ctx, s, schedule)
}

// upsertSchedule writes a schedule unless the stored one has a
// version at least as new: the WHERE of the upsert makes that
// a no-op, detected through the affected row count.
const upsertSchedule = `INSERT INTO ha_schedules(` + scheduleColumns + `, shard)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(id) DO UPDATE SET
			name = excluded.name,
			queue = excluded.queue,
			data = excluded.data,
			metadata = excluded.metadata,
			group_name = excluded.group_name,
			rule_type = excluded.rule_type,
			rule_expression = excluded.rule_expression,
			rule_interval_ms = excluded.rule_interval_ms,
			rule_interval_nanos = excluded.rule_interval_nanos,
			start_at = excluded.start_at,
			end_at = excluded.end_at,
			timezone = excluded.timezone,
			rule_offset_nanos = excluded.rule_offset_nanos,
			status = excluded.status,
			misfire_policy = excluded.misfire_policy,
			last_run_at = excluded.last_run_at,
			next_run_at = excluded.next_run_at,
			priority = excluded.priority,
			max_jobs = excluded.max_jobs,
			generated_jobs = excluded.generated_jobs,
			version = excluded.version,
			updated_at = excluded.updated_at
		WHERE excluded.version = 0 OR excluded.version > ha_schedules.version`

// SaveSchedules writes the batch in one transaction: one
// commit, one sync to disk.
func (s *Storage) SaveSchedules(ctx context.Context, schedules []*domain.JobSchedule) ([]error, error) {
	errs := make([]error, len(schedules))
	if len(schedules) == 0 {
		return errs, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}

	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, upsertSchedule)
	if err != nil {
		return nil, err
	}

	defer func() { _ = stmt.Close() }()

	now := time.Now().UnixMilli()
	for i, schedule := range schedules {
		if schedule.CreatedAt.IsZero() {
			schedule.CreatedAt = time.UnixMilli(now)
		}
		schedule.UpdatedAt = time.UnixMilli(now)

		res, err := stmt.ExecContext(ctx,
			schedule.ID,
			schedule.Name,
			schedule.Queue,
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
			int(schedule.Status),
			int(schedule.MisfirePolicy),
			optMillis(schedule.LastRunAt),
			optMillis(schedule.NextRunAt),
			schedule.Priority,
			schedule.MaxJobs,
			schedule.GeneratedJobs,
			schedule.Version,
			schedule.CreatedAt.UnixMilli(),
			schedule.UpdatedAt.UnixMilli(),
			domain.ScheduleShard(schedule.ID),
		)
		if err != nil {
			return nil, err
		}
		if n, err := res.RowsAffected(); err != nil {
			return nil, err
		} else if n == 0 {
			errs[i] = storage.ErrStaleVersion
		}
	}

	return errs, tx.Commit()
}

// ClaimOccurrences applies the claims in one transaction, so
// a batch costs one commit (one fsync) instead of one each.
func (s *Storage) ClaimOccurrences(ctx context.Context, claims []storage.Claim) ([]bool, error) {
	result := make([]bool, len(claims))
	if len(claims) == 0 {
		return result, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `
		UPDATE ha_schedules SET
			next_run_at = ?1,
			last_run_at = ?2,
			generated_jobs = generated_jobs + ?3,
			status = CASE
				WHEN ?1 IS NULL OR (max_jobs > 0 AND generated_jobs + ?3 >= max_jobs) THEN ?4
				ELSE status
			END,
			updated_at = CASE
				WHEN ?1 IS NULL OR (max_jobs > 0 AND generated_jobs + ?3 >= max_jobs) THEN ?2
				ELSE updated_at
			END
		WHERE id = ?5 AND status = ?6 AND (next_run_at = ?7 OR next_run_at IS NULL)`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = stmt.Close() }()

	now := time.Now().UnixMilli()
	for i, c := range claims {
		var nextMillis any
		if !c.Next.IsZero() {
			nextMillis = c.Next.UnixMilli()
		}

		res, err := stmt.ExecContext(ctx, nextMillis, now, c.Generated, int(domain.ScheduleFinished),
			c.ScheduleID, int(domain.ScheduleActive), c.Expected.UnixMilli())
		if err != nil {
			return nil, err
		}
		if n, err := res.RowsAffected(); err != nil {
			return nil, err
		} else if n == 0 {
			continue
		}

		for _, job := range c.Jobs {
			if err := saveJob(ctx, tx, job); err != nil {
				return nil, err
			}
		}
		result[i] = true
	}

	return result, tx.Commit()
}

func (s *Storage) RemoveSchedule(ctx context.Context, scheduleID string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM ha_schedules WHERE id = ?`, scheduleID)
	return err
}

// RemoveSchedules removes several schedules in one transaction
// (see storage.ScheduleBatchRemover). Missing IDs are ignored.
func (s *Storage) RemoveSchedules(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	for chunk := range slices.Chunk(ids, maxParams) {
		if _, err := tx.ExecContext(ctx, `DELETE FROM ha_schedules WHERE id IN (`+placeholders(len(chunk))+`)`, anySlice(chunk)...); err != nil {
			return err
		}
	}

	return tx.Commit()
}

func (s *Storage) LoadDueSchedules(ctx context.Context, q storage.DueQuery) ([]*domain.JobSchedule, error) {
	var filters string
	var args []any
	if !q.ChangedSince.IsZero() {
		filters += ` AND updated_at > ?`
		args = append(args, q.ChangedSince.UnixMilli())
	}
	if q.Shards != nil {
		filters += ` AND shard IN (` + placeholders(len(q.Shards)) + `)`
		for _, sh := range q.Shards {
			args = append(args, sh)
		}
	}

	active := int(domain.ScheduleActive)
	before := q.Before.UnixMilli()
	// NULLs sort first: an unset NextRunAt is due now.
	const order = ` ORDER BY next_run_at, id LIMIT ?`

	if !q.After.IsZero() {
		// Extending the window: unset NextRunAt is left out.
		all := append([]any{active, q.After.UnixMilli(), before}, args...)
		return s.selectSchedules(ctx, lightColumns,
			`WHERE status = ? AND next_run_at > ? AND next_run_at <= ?`+filters+order,
			append(all, limitOrAll(q.Limit))...)
	}

	// "next_run_at IS NULL OR next_run_at <= ?" would only
	// seek idx_schedules_due by status, reading every active
	// schedule: two ranges of the index instead.
	all := append([]any{active}, args...)
	all = append(all, active, before)
	all = append(all, args...)
	all = append(all, limitOrAll(q.Limit))
	rows := `SELECT ` + lightColumns + ` FROM ha_schedules WHERE status = ? AND next_run_at IS NULL` + filters +
		` UNION ALL SELECT ` + lightColumns + ` FROM ha_schedules WHERE status = ? AND next_run_at <= ?` + filters
	return s.selectSchedulesSQL(ctx, `SELECT * FROM (`+rows+`)`+order, all...)
}

func (s *Storage) LoadSchedules(ctx context.Context, ids []string) ([]*domain.JobSchedule, error) {
	return s.loadByID(ctx, scheduleColumns, ids)
}

// LoadSchedulesLight is LoadSchedules without Data and Metadata
// (see storage.LightScheduleLoader).
func (s *Storage) LoadSchedulesLight(ctx context.Context, ids []string) ([]*domain.JobSchedule, error) {
	return s.loadByID(ctx, lightColumns, ids)
}

func (s *Storage) loadByID(ctx context.Context, columns string, ids []string) ([]*domain.JobSchedule, error) {
	var result []*domain.JobSchedule
	for chunk := range slices.Chunk(ids, maxParams) {
		part, err := s.selectSchedules(ctx, columns, `WHERE id IN (`+placeholders(len(chunk))+`)`, anySlice(chunk)...)
		if err != nil {
			return nil, err
		}
		result = append(result, part...)
	}

	return result, nil
}

func (s *Storage) LoadSchedule(ctx context.Context, scheduleID string) (*domain.JobSchedule, error) {
	row := s.reads.QueryRowContext(ctx, `SELECT `+scheduleColumns+` FROM ha_schedules WHERE id = ?`, scheduleID)
	sch, err := scanSchedule(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s", storage.ErrScheduleNotFound, scheduleID)
	}

	if err != nil {
		return nil, fmt.Errorf("load schedule: %w", err)
	}

	return sch, nil
}

func (s *Storage) ListSchedules(ctx context.Context, q storage.ScheduleQuery) ([]*domain.JobSchedule, error) {
	where := `WHERE 1 = 1`
	var args []any

	if len(q.Statuses) > 0 {
		where += ` AND status IN (` + placeholders(len(q.Statuses)) + `)`
		for _, st := range q.Statuses {
			args = append(args, int(st))
		}
	}
	if q.Queue != "" {
		where += ` AND queue = ?`
		args = append(args, q.Queue)
	}
	if q.Group != "" {
		where += ` AND group_name = ? AND group_name <> ''`
		args = append(args, q.Group)
	}

	where += ` ORDER BY updated_at DESC, id LIMIT ? OFFSET ?`
	args = append(args, limitOrAll(q.Limit), q.Offset)

	return s.querySchedules(ctx, where, args...)
}

// GroupMembers returns the IDs of the schedules of a group, in
// ID order (see storage.ScheduleStore), from idx_schedules_group
// alone. Ungrouped schedules are no group's members.
func (s *Storage) GroupMembers(ctx context.Context, q storage.MemberQuery) ([]string, error) {
	if q.Group == "" {
		return nil, nil
	}

	where := `WHERE group_name = ? AND group_name <> '' AND id > ?`
	args := []any{q.Group, q.After}
	if len(q.Statuses) > 0 {
		where += ` AND status IN (` + placeholders(len(q.Statuses)) + `)`
		for _, st := range q.Statuses {
			args = append(args, int(st))
		}
	}
	args = append(args, limitOrAll(q.Limit))

	rows, err := s.reads.QueryContext(ctx, `SELECT id FROM ha_schedules `+where+` ORDER BY id LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}

	return ids, rows.Err()
}

// GroupScheduleCounts counts the schedules of a group by
// status, archived revisions included.
func (s *Storage) GroupScheduleCounts(ctx context.Context, group string) (map[domain.ScheduleStatus]int64, error) {
	counts := map[domain.ScheduleStatus]int64{}
	if group == "" {
		return counts, nil
	}

	rows, err := s.reads.QueryContext(ctx,
		`SELECT status, COUNT(*) FROM ha_schedules WHERE group_name = ? AND group_name <> '' GROUP BY status`, group)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var status int
		var n int64
		if err := rows.Scan(&status, &n); err != nil {
			return nil, err
		}
		counts[domain.ScheduleStatus(status)] = n
	}

	return counts, rows.Err()
}

func (s *Storage) UpdateScheduleStatus(ctx context.Context, scheduleID string, status domain.ScheduleStatus) error {
	_, err := s.db.ExecContext(ctx, `UPDATE ha_schedules SET status = ?,updated_at = ? WHERE id = ?`, int(status), time.Now().UnixMilli(), scheduleID)
	return err
}
