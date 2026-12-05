package redis

import (
	"context"
	"errors"

	"slices"

	"strconv"

	"github.com/redis/go-redis/v9"
	"time"
)

func (s *Storage) PurgeHistory(ctx context.Context, before time.Time, limit int) (int, error) {
	max := "(" + strconv.FormatInt(before.UnixMilli(), 10)

	// Completed jobs, with their entry in their schedule's index.
	jobs, err := s.rdb.ZRangeByScore(ctx, s.k.completed(), &redis.ZRangeBy{Min: "-inf", Max: max, Count: int64(limit)}).Result()
	if err != nil {
		return 0, err
	}
	if len(jobs) > 0 {
		pipe := s.rdb.Pipeline()
		owners := make([]*redis.StringCmd, len(jobs))
		for i, id := range jobs {
			owners[i] = pipe.HGet(ctx, s.k.job(id), "schedule_id")
		}
		if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
			return 0, err
		}

		pipe = s.rdb.TxPipeline()
		for i, id := range jobs {
			pipe.Del(ctx, s.k.job(id))
			pipe.ZRem(ctx, s.k.completed(), id)
			if sid := owners[i].Val(); sid != "" {
				pipe.ZRem(ctx, s.k.scheduleJobs(sid), id)
			}
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return 0, err
		}
	}

	// History schedules, with their jobs index.
	schedules := 0
	for _, st := range historyStatuses {
		if schedules >= limit {
			break
		}
		ids, err := s.rdb.ZRangeByScore(ctx, s.k.status(st), &redis.ZRangeBy{
			Min: "-inf", Max: max, Count: int64(limit - schedules),
		}).Result()
		if err != nil {
			return 0, err
		}
		if len(ids) == 0 {
			continue
		}
		pipe := s.rdb.TxPipeline()
		for _, id := range ids {
			pipe.Del(ctx, s.k.schedule(id), s.k.scheduleJobs(id))
			pipe.ZRem(ctx, s.k.status(st), id)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return 0, err
		}
		schedules += len(ids)
	}

	return len(jobs) + schedules, nil
}

func (s *Storage) Heartbeat(ctx context.Context, instanceID string, ttl time.Duration) ([]string, error) {
	now := time.Now()
	pipe := s.rdb.TxPipeline()
	if ttl > 0 {
		pipe.ZAdd(ctx, s.k.instances(), redis.Z{Score: float64(now.Add(ttl).UnixMilli()), Member: instanceID})
	} else {
		pipe.ZRem(ctx, s.k.instances(), instanceID)
	}
	pipe.ZRemRangeByScore(ctx, s.k.instances(), "-inf", strconv.FormatInt(now.UnixMilli(), 10))
	members := pipe.ZRange(ctx, s.k.instances(), 0, -1)
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}

	live := members.Val()
	slices.Sort(live)
	return live, nil
}
