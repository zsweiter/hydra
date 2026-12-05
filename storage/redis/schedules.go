package redis

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/redis/go-redis/v9"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
	"github.com/zsweiter/hydra/storage/internal/codec"
	"time"
)

func (s *Storage) SaveSchedule(ctx context.Context, schedule *domain.JobSchedule) error {
	return storage.SaveOne(ctx, s, schedule)
}

// saveScript writes a schedule and its indexes, unless the
// stored one has a version at least as new. Comparing and
// writing in one script needs no WATCH, so a batch of saves
// goes in one pipeline.
//
// KEYS: 1 schedule hash, 2 active set, 3 its due index,
// 4 changed index, 5-7 finished, cancelled and archived
// indexes.
//
// ARGV: 1 version, 2 status, 3 updated at, 4 next run (0:
// unset), 5 ID, then the hash fields and values.
var saveScript = redis.NewScript(fmt.Sprintf(`
	local version = tonumber(ARGV[1])
	if version > 0 then
		local stored = tonumber(redis.call('HGET', KEYS[1], 'version') or '0') or 0
		if stored >= version then return 0 end
	end
	redis.call('HSET', KEYS[1], unpack(ARGV, 6, #ARGV))

	local status, id = tonumber(ARGV[2]), ARGV[5]
	local history = {%[3]d, %[4]d, %[5]d}
	local ended = false
	for i, st in ipairs(history) do
		if st == status then
			ended = true
			redis.call('ZADD', KEYS[4 + i], ARGV[3], id)
		else
			redis.call('ZREM', KEYS[4 + i], id)
		end
	end
	if ended then
		redis.call('SREM', KEYS[2], id)
	else
		redis.call('SADD', KEYS[2], id)
	end
	if status == %[1]d then
		redis.call('ZADD', KEYS[3], ARGV[4], id)
		redis.call('ZADD', KEYS[4], ARGV[3], id)
	else
		redis.call('ZREM', KEYS[3], id)
		redis.call('ZREM', KEYS[4], id)
	end
	return 1
`, int(domain.ScheduleActive), int(domain.SchedulePaused),
	int(domain.ScheduleFinished), int(domain.ScheduleCancelled), int(domain.ScheduleArchived)))

func (s *Storage) SaveSchedules(ctx context.Context, schedules []*domain.JobSchedule) ([]error, error) {
	errs := make([]error, len(schedules))
	if len(schedules) == 0 {
		return errs, nil
	}

	now := time.Now().UnixMilli()
	calls := make([]scriptCall, len(schedules))
	for i, schedule := range schedules {
		if schedule.CreatedAt.IsZero() {
			schedule.CreatedAt = time.UnixMilli(now)
		}
		schedule.UpdatedAt = time.UnixMilli(now)

		args := []any{schedule.Version, int(schedule.Status), now, millisOrZero(schedule.NextRunAt), schedule.ID,
			"id", schedule.ID,
			"name", schedule.Name,
			"queue", schedule.Queue,
			"data", schedule.Data,
			"metadata", codec.MarshalMap(schedule.Metadata),
			"rule_type", string(schedule.Rule.Type),
			"rule_expression", schedule.Rule.Expression,
			"rule_interval_ms", schedule.Rule.IntervalMs,
			"rule_interval_nanos", schedule.Rule.IntervalNanos,
			"start_at", optMillis(schedule.Rule.StartAt),
			"end_at", optMillis(schedule.Rule.EndAt),
			"timezone", schedule.Rule.Timezone,
			"rule_offset_nanos", int64(schedule.Rule.Offset),
			"status", int(schedule.Status),
			"misfire_policy", int(schedule.MisfirePolicy),
			"last_run_at", optMillis(schedule.LastRunAt),
			"next_run_at", optMillis(schedule.NextRunAt),
			"priority", schedule.Priority,
			"max_jobs", schedule.MaxJobs,
			"generated_jobs", schedule.GeneratedJobs,
			"version", schedule.Version,
			"created_at", schedule.CreatedAt.UnixMilli(),
			"updated_at", now,
		}
		calls[i] = scriptCall{
			keys: []string{
				s.k.schedule(schedule.ID), s.k.activeSchedules(), s.k.due(domain.ScheduleShard(schedule.ID)), s.k.changed(),
				s.k.status(domain.ScheduleFinished), s.k.status(domain.ScheduleCancelled), s.k.status(domain.ScheduleArchived),
			},
			args: args,
		}
	}

	results, err := s.runScripts(ctx, saveScript, calls)
	if err != nil {
		return nil, err
	}
	for i, n := range results {
		if n == 0 {
			errs[i] = storage.ErrStaleVersion
		}
	}
	return errs, nil
}

// scriptCall is one run of a script in a pipeline.
type scriptCall struct {
	keys []string
	args []any
}

// runScripts runs script once per call in one pipeline and
// returns their integer results.
func (s *Storage) runScripts(ctx context.Context, script *redis.Script, calls []scriptCall) ([]int64, error) {
	pipe := s.rdb.Pipeline()
	cmds := make([]*redis.Cmd, len(calls))
	for i, c := range calls {
		cmds[i] = script.EvalSha(ctx, pipe, c.keys, c.args...)
	}
	_, err := pipe.Exec(ctx)

	// A node that lost its script cache (restart, failover, or a
	// cluster node that never saw the script) answers NOSCRIPT
	// without running it. Send the script itself for those calls
	// only: the others already ran, and running a claim twice
	// would report it as lost.
	if err != nil && redis.HasErrorPrefix(err, "NOSCRIPT") {
		pipe = s.rdb.Pipeline()
		for i, cmd := range cmds {
			if cmd.Err() != nil && redis.HasErrorPrefix(cmd.Err(), "NOSCRIPT") {
				cmds[i] = script.Eval(ctx, pipe, calls[i].keys, calls[i].args...)
			}
		}
		_, err = pipe.Exec(ctx)
	}
	if err != nil {
		return nil, err
	}

	results := make([]int64, len(cmds))
	for i, cmd := range cmds {
		n, err := cmd.Int64()
		if err != nil {
			return nil, err
		}
		results[i] = n
	}
	return results, nil
}

// index keeps a schedule in the indexes of its status: an
// active one in the active set, its shard's due index and the
// changed index; a paused one in the active set only; any
// other in its history status index.
func (s *Storage) index(ctx context.Context, pipe redis.Pipeliner, id string, status domain.ScheduleStatus, updatedMs, nextMs int64) {
	for _, st := range historyStatuses {
		if st != status {
			pipe.ZRem(ctx, s.k.status(st), id)
		}
	}
	if slices.Contains(historyStatuses, status) {
		pipe.SRem(ctx, s.k.activeSchedules(), id)
		pipe.ZAdd(ctx, s.k.status(status), redis.Z{Score: float64(updatedMs), Member: id})
	} else {
		pipe.SAdd(ctx, s.k.activeSchedules(), id)
	}

	due := s.k.due(domain.ScheduleShard(id))
	if status == domain.ScheduleActive {
		pipe.ZAdd(ctx, due, redis.Z{Score: float64(nextMs), Member: id})
		pipe.ZAdd(ctx, s.k.changed(), redis.Z{Score: float64(updatedMs), Member: id})
	} else {
		pipe.ZRem(ctx, due, id)
		pipe.ZRem(ctx, s.k.changed(), id)
	}
}

// claimScript claims one occurrence (see ClaimOccurrences) and
// stores its jobs, atomically, without WATCH.
//
// KEYS: 1 schedule hash, 2 its due index, 3 finished index,
// 4 active set, 5 changed index, 6 scheduled jobs, 7 queues,
// 8 the schedule's jobs index, then per job its hash and ready
// list.
//
// ARGV: 1 expected, 2 next (0: none), 3 now, 4 generated,
// 5 schedule ID, 6 job count, then per job: ID, queue, run at,
// created at, field count, fields and values.
var claimScript = redis.NewScript(fmt.Sprintf(`
	local st = redis.call('HMGET', KEYS[1], 'status', 'next_run_at', 'generated_jobs', 'max_jobs')
	if not st[1] or tonumber(st[1]) ~= %d then return 0 end
	local current = tonumber(st[2]) or 0
	if current ~= 0 and current ~= tonumber(ARGV[1]) then return 0 end

	local now = tonumber(ARGV[3])
	local generated = (tonumber(st[3]) or 0) + tonumber(ARGV[4])
	local maxJobs = tonumber(st[4]) or 0
	local nextRun = tonumber(ARGV[2])

	redis.call('HSET', KEYS[1], 'next_run_at', ARGV[2], 'last_run_at', ARGV[3], 'generated_jobs', generated)
	if nextRun == 0 or (maxJobs > 0 and generated >= maxJobs) then
		redis.call('HSET', KEYS[1], 'status', %d, 'updated_at', ARGV[3])
		redis.call('ZREM', KEYS[2], ARGV[5])
		redis.call('ZREM', KEYS[5], ARGV[5])
		redis.call('SREM', KEYS[4], ARGV[5])
		redis.call('ZADD', KEYS[3], ARGV[3], ARGV[5])
	else
		redis.call('ZADD', KEYS[2], ARGV[2], ARGV[5])
	end

	local a = 7
	for j = 1, tonumber(ARGV[6]) do
		local id, queue, runAt, created, n = ARGV[a], ARGV[a + 1], tonumber(ARGV[a + 2]), ARGV[a + 3], tonumber(ARGV[a + 4])
		redis.call('HSET', KEYS[7 + 2 * j], unpack(ARGV, a + 5, a + 4 + 2 * n))
		if runAt > now then
			redis.call('ZADD', KEYS[6], runAt, id)
		else
			redis.call('LPUSH', KEYS[8 + 2 * j], id)
		end
		redis.call('SADD', KEYS[7], queue)
		redis.call('ZADD', KEYS[8], created, id)
		a = a + 5 + 2 * n
	end
	return 1
`, int(domain.ScheduleActive), int(domain.ScheduleFinished)))

// ClaimOccurrences runs one claimScript per claim, all in one
// pipeline: one round trip for the batch.
func (s *Storage) ClaimOccurrences(ctx context.Context, claims []storage.Claim) ([]bool, error) {
	result := make([]bool, len(claims))
	if len(claims) == 0 {
		return result, nil
	}

	now := time.Now()
	calls := make([]scriptCall, len(claims))
	for i, c := range claims {
		var nextMs int64
		if !c.Next.IsZero() {
			nextMs = c.Next.UnixMilli()
		}
		keys := []string{
			s.k.schedule(c.ScheduleID), s.k.due(domain.ScheduleShard(c.ScheduleID)),
			s.k.status(domain.ScheduleFinished), s.k.activeSchedules(), s.k.changed(),
			s.k.scheduled(), s.k.queues(), s.k.scheduleJobs(c.ScheduleID),
		}
		args := []any{c.Expected.UnixMilli(), nextMs, now.UnixMilli(), c.Generated, c.ScheduleID, len(c.Jobs)}
		for _, job := range c.Jobs {
			stampJob(job, now)
			fields := jobFields(job)
			keys = append(keys, s.k.job(job.ID), s.k.ready(job.Queue))
			args = append(args, job.ID, job.Queue, job.RunAt.UnixMilli(), job.CreatedAt.UnixMilli(), len(fields)/2)
			args = append(args, fields...)
		}
		calls[i] = scriptCall{keys, args}
	}

	results, err := s.runScripts(ctx, claimScript, calls)
	if err != nil {
		return nil, err
	}
	for i, n := range results {
		result[i] = n == 1
	}
	return result, nil
}

func (s *Storage) DeleteSchedule(ctx context.Context, scheduleID string) error {
	pipe := s.rdb.TxPipeline()
	pipe.Del(ctx, s.k.schedule(scheduleID), s.k.scheduleJobs(scheduleID))
	pipe.SRem(ctx, s.k.activeSchedules(), scheduleID)
	pipe.ZRem(ctx, s.k.due(domain.ScheduleShard(scheduleID)), scheduleID)
	pipe.ZRem(ctx, s.k.changed(), scheduleID)
	for _, st := range historyStatuses {
		pipe.ZRem(ctx, s.k.status(st), scheduleID)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// DeleteSchedules removes several schedules and their indexes
// in one transaction (see storage.ScheduleBatchDeleter).
// Missing IDs are ignored.
func (s *Storage) DeleteSchedules(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}

	hashes := make([]string, 0, 2*len(ids))
	members := make([]any, len(ids))
	byShard := make(map[int][]any)
	for i, id := range ids {
		hashes = append(hashes, s.k.schedule(id), s.k.scheduleJobs(id))
		members[i] = id
		sh := domain.ScheduleShard(id)
		byShard[sh] = append(byShard[sh], id)
	}

	pipe := s.rdb.TxPipeline()
	pipe.Del(ctx, hashes...)
	pipe.SRem(ctx, s.k.activeSchedules(), members...)
	for sh, m := range byShard {
		pipe.ZRem(ctx, s.k.due(sh), m...)
	}
	pipe.ZRem(ctx, s.k.changed(), members...)
	for _, st := range historyStatuses {
		pipe.ZRem(ctx, s.k.status(st), members...)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// scheduleFields are the schedule hash fields read back, in
// the order parseScheduleValues expects: the first
// lightFieldCount are those the scheduler's window needs, the
// payload (data, metadata) comes last.
var scheduleFields = []string{
	"id", "name", "queue", "rule_type", "rule_expression", "rule_interval_ms", "rule_interval_nanos",
	"start_at", "end_at", "timezone", "rule_offset_nanos", "status", "misfire_policy",
	"last_run_at", "next_run_at", "priority", "max_jobs", "generated_jobs", "version",
	"created_at", "updated_at",
	"data", "metadata",
}

const lightFieldCount = 21

// lightFields are scheduleFields without the payload.
var lightFields = scheduleFields[:lightFieldCount]

// Positions in scheduleFields.
const (
	fID = iota
	fName
	fQueue
	fRuleType
	fRuleExpression
	fRuleIntervalMs
	fRuleIntervalNanos
	fStartAt
	fEndAt
	fTimezone
	fRuleOffsetNanos
	fStatus
	fMisfirePolicy
	fLastRunAt
	fNextRunAt
	fPriority
	fMaxJobs
	fGeneratedJobs
	fVersion
	fCreatedAt
	fUpdatedAt
	fData
	fMetadata
)

// parseScheduleValues builds a schedule from the values of an
// HMGET of scheduleFields (all of them, or lightFields), or
// returns nil when the hash does not exist.
func parseScheduleValues(v []any) *domain.JobSchedule {
	if len(v) < lightFieldCount || v[fID] == nil {
		return nil
	}
	str := func(i int) string {
		s, _ := v[i].(string)
		return s
	}
	num := func(i int) int64 { return parseInt(str(i)) }
	opt := func(i int) *time.Time {
		if t := num(i); t > 0 {
			v := time.UnixMilli(t)
			return &v
		}
		return nil
	}

	sch := &domain.JobSchedule{
		ID:            str(fID),
		Name:          str(fName),
		Queue:         str(fQueue),
		Priority:      int(num(fPriority)),
		MaxJobs:       int(num(fMaxJobs)),
		GeneratedJobs: int(num(fGeneratedJobs)),
		Version:       num(fVersion),
		Status:        domain.ScheduleStatus(int(num(fStatus))),
		MisfirePolicy: domain.MisfirePolicy(int(num(fMisfirePolicy))),
		CreatedAt:     time.UnixMilli(num(fCreatedAt)),
		UpdatedAt:     time.UnixMilli(num(fUpdatedAt)),
		LastRunAt:     opt(fLastRunAt),
		NextRunAt:     opt(fNextRunAt),
		Rule: domain.ScheduleRule{
			Type:          domain.ScheduleType(str(fRuleType)),
			Expression:    str(fRuleExpression),
			IntervalMs:    num(fRuleIntervalMs),
			IntervalNanos: num(fRuleIntervalNanos),
			Timezone:      str(fTimezone),
			Offset:        time.Duration(num(fRuleOffsetNanos)),
			StartAt:       opt(fStartAt),
			EndAt:         opt(fEndAt),
		},
	}
	if len(v) > fMetadata {
		if d, ok := v[fData].(string); ok {
			sch.Data = []byte(d)
		}
		if m, ok := v[fMetadata].(string); ok {
			sch.Metadata = codec.UnmarshalMap(m)
		}
	}
	return sch
}

// hmgetSchedules reads fields of the given schedules in one
// pipeline. The result is parallel to ids, nil where a
// schedule does not exist.
func (s *Storage) hmgetSchedules(ctx context.Context, ids []string, fields []string) ([]*domain.JobSchedule, error) {
	if len(ids) == 0 {
		return nil, nil
	}

	pipe := s.rdb.Pipeline()
	cmds := make([]*redis.SliceCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.HMGet(ctx, s.k.schedule(id), fields...)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}

	out := make([]*domain.JobSchedule, len(ids))
	for i, c := range cmds {
		out[i] = parseScheduleValues(c.Val())
	}
	return out, nil
}

func (s *Storage) LoadSchedules(ctx context.Context, ids []string) ([]*domain.JobSchedule, error) {
	return s.loadSchedules(ctx, ids, scheduleFields)
}

// LoadSchedulesLight is LoadSchedules without Data and Metadata
// (see storage.LightScheduleLoader).
func (s *Storage) LoadSchedulesLight(ctx context.Context, ids []string) ([]*domain.JobSchedule, error) {
	return s.loadSchedules(ctx, ids, lightFields)
}

func (s *Storage) loadSchedules(ctx context.Context, ids []string, fields []string) ([]*domain.JobSchedule, error) {
	schs, err := s.hmgetSchedules(ctx, ids, fields)
	if err != nil || len(schs) == 0 {
		return nil, err
	}
	return slices.DeleteFunc(schs, func(sch *domain.JobSchedule) bool { return sch == nil }), nil
}

func (s *Storage) LoadSchedule(ctx context.Context, scheduleID string) (*domain.JobSchedule, error) {
	values, err := s.rdb.HMGet(ctx, s.k.schedule(scheduleID), scheduleFields...).Result()
	if err != nil {
		return nil, err
	}

	sch := parseScheduleValues(values)
	if sch == nil {
		return nil, fmt.Errorf("schedule not found: %s", scheduleID)
	}
	return sch, nil
}

func (s *Storage) UpdateScheduleStatus(ctx context.Context, scheduleID string, status domain.ScheduleStatus) error {
	next, err := s.rdb.HGet(ctx, s.k.schedule(scheduleID), "next_run_at").Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return err
	}

	now := time.Now().UnixMilli()
	pipe := s.rdb.TxPipeline()
	pipe.HSet(ctx, s.k.schedule(scheduleID), "status", int(status), "updated_at", now)
	s.index(ctx, pipe, scheduleID, status, now, parseInt(next))
	_, err = pipe.Exec(ctx)
	return err
}

// loadActive returns all active and paused schedules.
func (s *Storage) loadActive(ctx context.Context) ([]*domain.JobSchedule, error) {
	ids, err := s.rdb.SMembers(ctx, s.k.activeSchedules()).Result()
	if err != nil {
		return nil, err
	}
	return s.LoadSchedules(ctx, ids)
}

func (s *Storage) ListSchedules(ctx context.Context, q storage.ScheduleQuery) ([]*domain.JobSchedule, error) {
	statuses := q.Statuses
	if len(statuses) == 0 {
		statuses = append([]domain.ScheduleStatus{domain.ScheduleActive, domain.SchedulePaused}, historyStatuses...)
	}
	matches := func(sch *domain.JobSchedule) bool {
		return slices.Contains(statuses, sch.Status) && (q.Queue == "" || sch.Queue == q.Queue)
	}

	var result []*domain.JobSchedule

	if slices.Contains(statuses, domain.ScheduleActive) || slices.Contains(statuses, domain.SchedulePaused) {
		active, err := s.loadActive(ctx)
		if err != nil {
			return nil, err
		}
		for _, sch := range active {
			if matches(sch) {
				result = append(result, sch)
			}
		}
	}

	// History can be large: read each status index newest first,
	// only as deep as the requested page needs.
	want := q.Offset + q.Limit
	for _, st := range historyStatuses {
		if !slices.Contains(statuses, st) {
			continue
		}
		found := 0
		for start := int64(0); q.Limit <= 0 || found < want; start += 100 {
			ids, err := s.rdb.ZRevRange(ctx, s.k.status(st), start, start+99).Result()
			if err != nil {
				return nil, err
			}
			page, err := s.LoadSchedules(ctx, ids)
			if err != nil {
				return nil, err
			}
			for _, sch := range page {
				if matches(sch) {
					result = append(result, sch)
					found++
				}
			}
			if len(ids) < 100 {
				break
			}
		}
	}

	sort.Slice(result, func(i, j int) bool {
		if result[i].UpdatedAt.Equal(result[j].UpdatedAt) {
			return result[i].ID < result[j].ID
		}
		return result[i].UpdatedAt.After(result[j].UpdatedAt)
	})
	return page(result, q.Offset, q.Limit), nil
}
