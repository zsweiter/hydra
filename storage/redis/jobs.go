package redis

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"

	"time"

	"github.com/redis/go-redis/v9"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
	"github.com/zsweiter/hydra/storage/internal/codec"
)

func (s *Storage) SaveJob(ctx context.Context, job *domain.Job) error {
	pipe := s.rdb.Pipeline()
	s.queueSaveJob(ctx, pipe, job)
	_, err := pipe.Exec(ctx)
	return err
}

// jobFields returns the hash fields persisting job.
func jobFields(job *domain.Job) []any {
	return []any{
		"id", job.ID,
		"name", job.Name,
		"queue", job.Queue,
		"group", job.Group,
		"data", job.Data,
		"metadata", codec.MarshalMap(job.Metadata),
		"run_at", job.RunAt.UnixMilli(),
		"priority", job.Priority,
		"status", "pending",
		"attempts", job.Attempts,
		"max_attempts", job.MaxAttempts,
		"backoff_type", int(job.Backoff.Type),
		"backoff_base_ms", job.Backoff.BaseMs,
		"backoff_max_ms", job.Backoff.MaxMs,
		"schedule_id", nilStr(job.ScheduleID),
		"idempotency_key", job.IdempotencyKey,
		"created_at", job.CreatedAt.UnixMilli(),
		"updated_at", job.UpdatedAt.UnixMilli(),
	}
}

func stampJob(job *domain.Job, now time.Time) {
	if job.CreatedAt.IsZero() {
		job.CreatedAt = now
	}
	job.UpdatedAt = now
	job.Status = domain.StatusPending
}

// queueSaveJob queues the commands persisting job on pipe, so
// they can run in a plain pipeline or a MULTI transaction.
func (s *Storage) queueSaveJob(ctx context.Context, pipe redis.Pipeliner, job *domain.Job) {
	now := time.Now()
	stampJob(job, now)

	pipe.HSet(ctx, s.k.job(job.ID), jobFields(job)...)

	if job.RunAt.After(now) {
		pipe.ZAdd(ctx, s.k.scheduled(), redis.Z{Score: float64(job.RunAt.UnixMilli()), Member: job.ID})
	} else {
		pipe.LPush(ctx, s.k.ready(job.Queue), job.ID)
	}

	pipe.SAdd(ctx, s.k.queues(), job.Queue)
	if job.ScheduleID != nil {
		pipe.ZAdd(ctx, s.k.scheduleJobs(*job.ScheduleID), redis.Z{Score: float64(job.CreatedAt.UnixMilli()), Member: job.ID})
	}
	if job.Group != "" {
		pipe.ZAdd(ctx, s.k.groupJobs(job.Group), redis.Z{Score: float64(job.CreatedAt.UnixMilli()), Member: job.ID})
	}
}

func (s *Storage) RemoveJob(ctx context.Context, queue domain.QueueName, jobID string) error {
	fields, err := s.rdb.HMGet(ctx, s.k.job(jobID), "status", "queue", "schedule_id", "group").Result()
	if err != nil {
		return err
	}

	if fields[0] == nil || fmt.Sprint(fields[1]) != string(queue) {
		return fmt.Errorf("%w: %s", storage.ErrJobNotFound, jobID)
	}

	status := fmt.Sprint(fields[0])
	if status == "processing" || status == "completed" {
		return fmt.Errorf("%w: %s", storage.ErrJobNotRemovable, jobID)
	}

	pipe := s.rdb.Pipeline()
	pipe.Del(ctx, s.k.job(jobID))
	pipe.LRem(ctx, s.k.ready(fmt.Sprint(fields[1])), 0, jobID)
	pipe.ZRem(ctx, s.k.scheduled(), jobID)
	if sid, ok := fields[2].(string); ok && sid != "" {
		pipe.ZRem(ctx, s.k.scheduleJobs(sid), jobID)
	}
	if g, ok := fields[3].(string); ok && g != "" {
		pipe.ZRem(ctx, s.k.groupJobs(g), jobID)
	}

	_, err = pipe.Exec(ctx)
	return err
}

// claimJobsScript pops up to ARGV[1] IDs and leases them until
// ARGV[2] in one atomic step. The job hashes are updated
// afterwards: a crash in between leaves a lease that expires,
// and the job is recovered.
var claimJobsScript = redis.NewScript(`
	local ids = redis.call('LRANGE', KEYS[1], 0, ARGV[1] - 1)
	if #ids == 0 then return {} end
	redis.call('LTRIM', KEYS[1], ARGV[1], -1)
	for _, id in ipairs(ids) do
		redis.call('ZADD', KEYS[2], ARGV[2], id)
	end
	return ids
`)

func (s *Storage) ClaimJobs(ctx context.Context, queue domain.QueueName, workerID string, n int, ttl time.Duration) ([]storage.LeasedJob, error) {
	now := time.Now().UnixMilli()
	ids, err := claimJobsScript.Run(ctx, s.rdb, []string{s.k.ready(queue), s.k.leases()}, n, now+ttl.Milliseconds()).StringSlice()
	if err != nil || len(ids) == 0 {
		return nil, err
	}

	pipe := s.rdb.TxPipeline()
	hashes := make([]*redis.MapStringStringCmd, len(ids))
	for i, id := range ids {
		pipe.HSet(ctx, s.k.job(id), "status", "processing", "updated_at", now)
		hashes[i] = pipe.HGetAll(ctx, s.k.job(id))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}

	result := make([]storage.LeasedJob, 0, len(ids))
	for _, h := range hashes {
		result = append(result, storage.LeasedJob{Job: parseJob(h.Val())})
	}

	return result, nil
}

func (s *Storage) loadJob(ctx context.Context, id string) (*domain.Job, error) {
	data, err := s.rdb.HGetAll(ctx, s.k.job(id)).Result()
	if err != nil {
		return nil, err
	}

	if len(data) == 0 {
		return nil, fmt.Errorf("job not found: %s", id)
	}

	return parseJob(data), nil
}

func parseJob(data map[string]string) *domain.Job {
	job := &domain.Job{
		ID:             data["id"],
		Name:           data["name"],
		Queue:          data["queue"],
		Group:          data["group"],
		Data:           []byte(data["data"]),
		Metadata:       codec.UnmarshalMap(data["metadata"]),
		Priority:       int(parseInt(data["priority"])),
		Status:         domain.ParseJobStatus(data["status"]),
		Attempts:       int(parseInt(data["attempts"])),
		MaxAttempts:    int(parseInt(data["max_attempts"])),
		IdempotencyKey: data["idempotency_key"],
	}

	job.Backoff.Type = domain.BackoffType(parseInt(data["backoff_type"]))
	job.Backoff.BaseMs = parseInt(data["backoff_base_ms"])
	job.Backoff.MaxMs = parseInt(data["backoff_max_ms"])
	job.RunAt = time.UnixMilli(parseInt(data["run_at"]))
	job.CreatedAt = time.UnixMilli(parseInt(data["created_at"]))
	job.UpdatedAt = time.UnixMilli(parseInt(data["updated_at"]))

	if sid := data["schedule_id"]; sid != "" {
		job.ScheduleID = &sid
	}

	return job
}

func (s *Storage) AckJobs(ctx context.Context, jobIDs []string) error {
	if len(jobIDs) == 0 {
		return nil
	}

	now := time.Now().UnixMilli()
	members := make([]any, len(jobIDs))
	done := make([]redis.Z, len(jobIDs))
	for i, id := range jobIDs {
		members[i] = id
		done[i] = redis.Z{Score: float64(now), Member: id}
	}

	pipe := s.rdb.TxPipeline()
	pipe.ZRem(ctx, s.k.leases(), members...)
	for _, id := range jobIDs {
		pipe.HSet(ctx, s.k.job(id), "status", "completed", "updated_at", now)
		// New data given while it ran: the job completed with
		// the data recorded.
		pipe.HDel(ctx, s.k.job(id), fieldNextData)
	}
	pipe.ZAdd(ctx, s.k.completed(), done...)

	_, err := pipe.Exec(ctx)
	return err
}

func (s *Storage) ExtendLease(ctx context.Context, jobID string, ttl time.Duration) error {
	pipe := s.rdb.Pipeline()
	// XX only updates an existing lease. Whether there is one is
	// read back: CH would report an extension to the same
	// millisecond as none.
	pipe.ZAddArgs(ctx, s.k.leases(), redis.ZAddArgs{
		XX:      true,
		Members: []redis.Z{{Score: float64(time.Now().Add(ttl).UnixMilli()), Member: jobID}},
	})

	leased := pipe.ZScore(ctx, s.k.leases(), jobID)
	interrupted := pipe.HExists(ctx, s.k.job(jobID), fieldNextData)
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return err
	}

	if errors.Is(leased.Err(), redis.Nil) {
		return fmt.Errorf("lease not found: %s", jobID)
	}

	if interrupted.Val() {
		return storage.ErrInterrupted
	}

	return nil
}

// fieldNextData holds, in the hash of a job given new data
// while it runs, that data until the job runs again
// (storage.RunningJobInterrupter): the paths back to pending move
// it into data, the others delete it.
const fieldNextData = "next_data"

// nextDataLua defines, for the scripts that put a job back to
// pending, apply_next_data(key): it moves the next_data of the
// job hash key, if any, into its data.
const nextDataLua = `
	local function apply_next_data(key)
		local v = redis.call('HGET', key, 'next_data')
		if v then
			redis.call('HSET', key, 'data', v)
			redis.call('HDEL', key, 'next_data')
		end
	end
`

// applyNextData applies the next_data of the job hash KEYS[1].
// It returns 1: a nil reply would fail the transaction it runs
// in.
const applyNextData = nextDataLua + `
	apply_next_data(KEYS[1])
	return 1
`

// interruptScript gives the data ARGV[1] to the jobs KEYS[2..]
// (ARGV[2..] their IDs) holding a lease in KEYS[1], and returns
// the IDs of those that run with other data. A lease taken but
// not marked processing yet gets it in data: ClaimJobs reads the
// hash afterwards. A job given back the data it runs with has
// nothing to run again.
var interruptScript = redis.NewScript(`
	local ids = {}
	for i = 2, #KEYS do
		local id = ARGV[i]
		if redis.call('ZSCORE', KEYS[1], id) then
			if redis.call('HGET', KEYS[i], 'status') ~= 'processing' then
				redis.call('HSET', KEYS[i], 'data', ARGV[1])
			elseif redis.call('HGET', KEYS[i], 'data') == ARGV[1] then
				redis.call('HDEL', KEYS[i], 'next_data')
			else
				redis.call('HSET', KEYS[i], 'next_data', ARGV[1])
				table.insert(ids, id)
			end
		end
	end
	return ids
`)

func (s *Storage) InterruptRunningJobs(ctx context.Context, scheduleID string, data []byte) ([]string, error) {
	ids, err := s.rdb.ZRange(ctx, s.k.scheduleJobs(scheduleID), 0, -1).Result()
	if err != nil {
		return nil, err
	}

	var changed []string
	for chunk := range slices.Chunk(ids, updatePendingChunk) {
		keys := make([]string, 0, len(chunk)+1)
		args := make([]any, 0, len(chunk)+1)
		keys = append(keys, s.k.leases())
		args = append(args, data)
		for _, id := range chunk {
			keys = append(keys, s.k.job(id))
			args = append(args, id)
		}

		got, err := interruptScript.Run(ctx, s.rdb, keys, args...).StringSlice()
		if err != nil {
			return changed, err
		}
		changed = append(changed, got...)
	}

	return changed, nil
}

// releaseScript puts the job of hash KEYS[2] (ID ARGV[1]) back
// on its ready list KEYS[3], due ARGV[2], if it holds a lease
// in KEYS[1], and reports whether it did.
var releaseScript = redis.NewScript(nextDataLua + `
	if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then return 0 end
	apply_next_data(KEYS[2])
	redis.call('HSET', KEYS[2], 'status', 'pending', 'run_at', ARGV[2], 'updated_at', ARGV[2])
	redis.call('LPUSH', KEYS[3], ARGV[1])
	return 1
`)

func (s *Storage) ReleaseJob(ctx context.Context, jobID string) error {
	queue, err := s.rdb.HGet(ctx, s.k.job(jobID), "queue").Result()
	if err != nil {
		return fmt.Errorf("release %s: %w", jobID, err)
	}

	n, err := releaseScript.Run(ctx, s.rdb, []string{s.k.leases(), s.k.job(jobID), s.k.ready(queue)},
		jobID, time.Now().UnixMilli()).Int()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("job not processing: %s", jobID)
	}
	return nil
}

func (s *Storage) FailJob(ctx context.Context, job *domain.Job, failErr error) (storage.FailResult, error) {
	now := time.Now()
	nextRun, retry := job.Fail(now)

	// Whether to retry is decided here, so a transaction is
	// enough: no keys built at run time.
	pipe := s.rdb.TxPipeline()
	pipe.ZRem(ctx, s.k.leases(), job.ID)

	if retry {
		// Retried with the data given while it ran, if any.
		pipe.Eval(ctx, applyNextData, []string{s.k.job(job.ID)})
		pipe.HSet(ctx, s.k.job(job.ID), "status", "pending", "attempts", job.Attempts,
			"run_at", nextRun.UnixMilli(), "updated_at", now.UnixMilli())
		pipe.ZAdd(ctx, s.k.scheduled(), redis.Z{Score: float64(nextRun.UnixMilli()), Member: job.ID})
		if _, err := pipe.Exec(ctx); err != nil {
			return storage.FailResult{}, err
		}
		job.RunAt = nextRun
		return storage.FailResult{Action: storage.FailActionRetry, NextRunAt: nextRun}, nil
	}

	pipe.HSet(ctx, s.k.job(job.ID), "status", "dead_letter", "attempts", job.Attempts, "updated_at", now.UnixMilli())
	pipe.HDel(ctx, s.k.job(job.ID), fieldNextData)
	// A job dead-lettered again replaces its entry.
	pipe.HSet(ctx, s.k.dlq(job.ID), "id", job.ID, "queue", job.Queue, "payload", job.Data, "error", failErr.Error(),
		"failed_at", now.Format(time.RFC3339), "attempts", job.Attempts)
	pipe.SAdd(ctx, s.k.dlqIndex(), job.ID)
	if _, err := pipe.Exec(ctx); err != nil {
		return storage.FailResult{}, err
	}

	return storage.FailResult{Action: storage.FailActionDeadLetter}, nil
}

func (s *Storage) ReadyQueues(ctx context.Context) ([]domain.QueueName, error) {
	counts, err := s.readyCounts(ctx)
	if err != nil {
		return nil, err
	}

	queues := make([]domain.QueueName, 0, len(counts))
	for q := range counts {
		queues = append(queues, q)
	}
	return queues, nil
}

// readyCounts returns the ready-list length of every queue
// that has ready jobs.
func (s *Storage) readyCounts(ctx context.Context) (map[domain.QueueName]int64, error) {
	names, err := s.rdb.SMembers(ctx, s.k.queues()).Result()
	if err != nil {
		return nil, err
	}

	pipe := s.rdb.Pipeline()
	lens := make([]*redis.IntCmd, len(names))
	for i, q := range names {
		lens[i] = pipe.LLen(ctx, s.k.ready(q))
	}
	if len(names) > 0 {
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, err
		}
	}

	counts := make(map[domain.QueueName]int64)
	for i, q := range names {
		if n := lens[i].Val(); n > 0 {
			counts[q] = n
		}
	}
	return counts, nil
}

// updatePendingDataScript sets the data of the job hashes
// KEYS[2..] whose job is pending and not leased (KEYS[1]),
// checked atomically with the write: ClaimJobs leases a job in
// one step and marks its hash afterwards. ARGV holds the data,
// the update time and the job IDs.
var updatePendingDataScript = redis.NewScript(`
	local n = 0
	for i = 2, #KEYS do
		if redis.call('HGET', KEYS[i], 'status') == 'pending' and not redis.call('ZSCORE', KEYS[1], ARGV[i + 1]) then
			redis.call('HSET', KEYS[i], 'data', ARGV[1], 'updated_at', ARGV[2])
			n = n + 1
		end
	end
	return n
`)

// updatePendingChunk caps the jobs of one script call.
const updatePendingChunk = 500

func (s *Storage) UpdatePendingJobData(ctx context.Context, scheduleID string, data []byte) (int, error) {
	ids, err := s.rdb.ZRange(ctx, s.k.scheduleJobs(scheduleID), 0, -1).Result()
	if err != nil {
		return 0, err
	}

	now := time.Now().UnixMilli()
	total := 0
	for chunk := range slices.Chunk(ids, updatePendingChunk) {
		keys := make([]string, 0, len(chunk)+1)
		args := make([]any, 0, len(chunk)+2)
		keys = append(keys, s.k.leases())
		args = append(args, data, now)
		for _, id := range chunk {
			keys = append(keys, s.k.job(id))
			args = append(args, id)
		}
		n, err := updatePendingDataScript.Run(ctx, s.rdb, keys, args...).Int()
		if err != nil {
			return total, err
		}
		total += n
	}

	return total, nil
}

// requeueScript moves job IDs onto their ready lists if each is
// still in the set KEYS[1] with a score up to ARGV[1]. KEYS holds,
// per ID in ARGV[2..], its job hash and ready list, so the
// script touches only declared keys. Checking membership makes
// it safe against instances doing the same concurrently.
var requeueScript = redis.NewScript(nextDataLua + `
	local n = 0
	for i = 2, #ARGV do
		local id = ARGV[i]
		local score = redis.call('ZSCORE', KEYS[1], id)
		if score and tonumber(score) <= tonumber(ARGV[1]) then
			redis.call('ZREM', KEYS[1], id)
			redis.call('LPUSH', KEYS[2 * i - 1], id)
			redis.call('HSET', KEYS[2 * i - 2], 'status', 'pending', 'updated_at', ARGV[1])
			apply_next_data(KEYS[2 * i - 2])
			n = n + 1
		end
	end
	return n
`)

// requeue moves the given IDs of set back to their ready
// lists, as requeueScript describes. IDs whose job is gone are
// just removed from the set.
func (s *Storage) requeue(ctx context.Context, set string, ids []string, upTo int64) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}

	pipe := s.rdb.Pipeline()
	queues := make([]*redis.StringCmd, len(ids))
	for i, id := range ids {
		queues[i] = pipe.HGet(ctx, s.k.job(id), "queue")
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return 0, err
	}

	keys := []string{set}
	args := []any{upTo}
	var gone []any
	for i, id := range ids {
		queue, err := queues[i].Result()
		if err != nil {
			gone = append(gone, id)
			continue
		}
		keys = append(keys, s.k.job(id), s.k.ready(queue))
		args = append(args, id)
	}
	if len(gone) > 0 {
		if err := s.rdb.ZRem(ctx, set, gone...).Err(); err != nil {
			return 0, err
		}
	}
	if len(args) == 1 {
		return 0, nil
	}
	return requeueScript.Run(ctx, s.rdb, keys, args...).Int()
}

func (s *Storage) PromoteScheduled(ctx context.Context, now time.Time, limit int) (int, error) {
	nowMs := now.UnixMilli()
	ids, err := s.rdb.ZRangeByScore(ctx, s.k.scheduled(), &redis.ZRangeBy{
		Min: "-inf", Max: strconv.FormatInt(nowMs, 10), Count: int64(limit),
	}).Result()
	if err != nil {
		return 0, err
	}
	return s.requeue(ctx, s.k.scheduled(), ids, nowMs)
}

func (s *Storage) RecoverOrphaned(ctx context.Context, before time.Time) (int, error) {
	beforeMs := before.UnixMilli()
	// The script re-checks each lease, so one extended or acked
	// meanwhile is left alone.
	ids, err := s.rdb.ZRangeByScore(ctx, s.k.leases(), &redis.ZRangeBy{
		Min: "-inf", Max: strconv.FormatInt(beforeMs, 10),
	}).Result()
	if err != nil {
		return 0, err
	}
	return s.requeue(ctx, s.k.leases(), ids, beforeMs)
}

// ListJobs reads the index of the schedule, or else of the
// group, newest first, and checks the group of each job when
// both are set.
func (s *Storage) ListJobs(ctx context.Context, q storage.JobQuery) ([]*domain.Job, error) {
	var index string
	switch {
	case q.ScheduleID != "":
		index = s.k.scheduleJobs(q.ScheduleID)
	case q.Group != "":
		index = s.k.groupJobs(q.Group)
	default:
		return nil, nil
	}

	before := q.Before
	if before.IsZero() {
		before = time.Now().Add(time.Millisecond)
	}

	var result []*domain.Job
	for start := int64(0); ; start += 100 {
		ids, err := s.rdb.ZRevRange(ctx, index, start, start+99).Result()
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			job, err := s.loadJob(ctx, id)
			if err != nil || !job.UpdatedAt.Before(before) ||
				(q.Group != "" && job.Group != q.Group) ||
				(len(q.Statuses) > 0 && !slices.Contains(q.Statuses, job.Status)) {
				continue
			}
			result = append(result, job)
		}
		if len(ids) < 100 || (q.Limit > 0 && len(result) >= q.Limit) {
			break
		}
	}

	sort.Slice(result, func(i, j int) bool { return result[i].UpdatedAt.After(result[j].UpdatedAt) })
	return page(result, 0, q.Limit), nil
}

func (s *Storage) SetQueuePaused(ctx context.Context, queue domain.QueueName, paused bool) error {
	if paused {
		return s.rdb.SAdd(ctx, s.k.pausedQueues(), queue).Err()
	}
	return s.rdb.SRem(ctx, s.k.pausedQueues(), queue).Err()
}

func (s *Storage) PausedQueues(ctx context.Context) ([]domain.QueueName, error) {
	return s.rdb.SMembers(ctx, s.k.pausedQueues()).Result()
}

func (s *Storage) ListDLQ(ctx context.Context, queue domain.QueueName) ([]storage.DeadLetter, error) {
	ids, err := s.rdb.SMembers(ctx, s.k.dlqIndex()).Result()
	if err != nil || len(ids) == 0 {
		return nil, err
	}

	pipe := s.rdb.Pipeline()
	entries := make([]*redis.MapStringStringCmd, len(ids))
	for i, id := range ids {
		entries[i] = pipe.HGetAll(ctx, s.k.dlq(id))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}

	var result []storage.DeadLetter
	var legacy []int // entries stored without their payload
	for _, e := range entries {
		data := e.Val()
		if len(data) == 0 {
			continue
		}
		dl := storage.DeadLetter{
			ID:       data["id"],
			Queue:    data["queue"],
			Error:    data["error"],
			Attempts: int(parseInt(data["attempts"])),
		}
		if ft := data["failed_at"]; ft != "" {
			dl.FailedAt, _ = time.Parse(time.RFC3339, ft)
		}
		if queue != "" && dl.Queue != queue {
			continue
		}
		if p, ok := data["payload"]; ok {
			dl.Payload = []byte(p)
		} else {
			legacy = append(legacy, len(result))
		}
		result = append(result, dl)
	}

	// Entries written before the payload was stored with them:
	// the job hash, kept as dead_letter, still holds it.
	if len(legacy) > 0 {
		pipe := s.rdb.Pipeline()
		data := make([]*redis.StringCmd, len(legacy))
		for i, r := range legacy {
			data[i] = pipe.HGet(ctx, s.k.job(result[r].ID), "data")
		}
		if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
			return nil, err
		}
		for i, r := range legacy {
			if v, err := data[i].Result(); err == nil {
				result[r].Payload = []byte(v)
			}
		}
	}

	// Newest first, as the SQL stores list them.
	slices.SortFunc(result, func(a, b storage.DeadLetter) int {
		if c := b.FailedAt.Compare(a.FailedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})

	return result, nil
}

func (s *Storage) RequeueDLQ(ctx context.Context, jobID string) error {
	queue, err := s.rdb.HGet(ctx, s.k.dlq(jobID), "queue").Result()
	if errors.Is(err, redis.Nil) {
		return fmt.Errorf("dead letter not found: %s", jobID)
	}
	if err != nil {
		return err
	}

	pipe := s.rdb.TxPipeline()
	pipe.Del(ctx, s.k.dlq(jobID))
	pipe.SRem(ctx, s.k.dlqIndex(), jobID)
	now := time.Now().UnixMilli()
	pipe.HSet(ctx, s.k.job(jobID), "status", "pending", "attempts", 0,
		"run_at", now, "updated_at", now)
	pipe.LPush(ctx, s.k.ready(queue), jobID)

	_, err = pipe.Exec(ctx)

	return err
}

func (s *Storage) NextScheduledAt(ctx context.Context) (time.Time, error) {
	entries, err := s.rdb.ZRangeWithScores(ctx, s.k.scheduled(), 0, 0).Result()
	if err != nil || len(entries) == 0 {
		return time.Time{}, err
	}

	return time.UnixMilli(int64(entries[0].Score)), nil
}
