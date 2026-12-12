package redis

import (
	"context"
	"errors"
	"slices"

	"github.com/redis/go-redis/v9"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

// groupPage is how many group members are read at once.
const groupPage = 1000

// hmget reads fields of the hashes of ids in one pipeline.
func (s *Storage) hmget(ctx context.Context, key func(string) string, ids []string, fields ...string) ([][]any, error) {
	if len(ids) == 0 {
		return nil, nil
	}

	pipe := s.rdb.Pipeline()
	cmds := make([]*redis.SliceCmd, len(ids))

	for i, id := range ids {
		cmds[i] = pipe.HMGet(ctx, key(id), fields...)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}

	out := make([][]any, len(ids))
	for i, c := range cmds {
		out[i] = c.Val()
	}

	return out, nil
}

// asString returns an HMGET value, "" for a missing one.
func asString(v any) string {
	s, _ := v.(string)
	return s
}

// GroupMembers pages through the group's index by ID. Each
// member is checked against its hash: a delete racing a save
// that moves the schedule can leave a stale entry.
func (s *Storage) GroupMembers(ctx context.Context, q storage.MemberQuery) ([]string, error) {
	if q.Group == "" {
		return nil, nil
	}
	min := "-"
	if q.After != "" {
		min = "(" + q.After
	}

	var out []string
	for {
		ids, err := s.rdb.ZRangeByLex(ctx, s.k.groupSchedules(q.Group), &redis.ZRangeBy{
			Min: min, Max: "+", Count: groupPage,
		}).Result()
		if err != nil || len(ids) == 0 {
			return out, err
		}
		vals, err := s.hmget(ctx, s.k.schedule, ids, "group", "status")
		if err != nil {
			return nil, err
		}

		for i, id := range ids {
			if asString(vals[i][0]) != q.Group {
				continue
			}
			st := domain.ScheduleStatus(int(parseInt(asString(vals[i][1]))))
			if len(q.Statuses) > 0 && !slices.Contains(q.Statuses, st) {
				continue
			}
			out = append(out, id)
			if q.Limit > 0 && len(out) == q.Limit {
				return out, nil
			}
		}

		if len(ids) < groupPage {
			return out, nil
		}

		min = "(" + ids[len(ids)-1]
	}
}

// groupStatuses calls fn with the stored status of every member
// of the group index whose hash (key) is still in the group.
// It reads every member: O(group size).
func (s *Storage) groupStatuses(ctx context.Context, index string, key func(string) string, group string, fn func(status string)) error {
	for start := int64(0); ; start += groupPage {
		ids, err := s.rdb.ZRange(ctx, index, start, start+groupPage-1).Result()
		if err != nil || len(ids) == 0 {
			return err
		}
		vals, err := s.hmget(ctx, key, ids, "group", "status")
		if err != nil {
			return err
		}

		for _, v := range vals {
			if asString(v[0]) == group {
				fn(asString(v[1]))
			}
		}

		if len(ids) < groupPage {
			return nil
		}
	}
}

// GroupScheduleCounts counts the group's schedules by status,
// reading each one's: O(group size).
func (s *Storage) GroupScheduleCounts(ctx context.Context, group string) (map[domain.ScheduleStatus]int64, error) {
	counts := map[domain.ScheduleStatus]int64{}
	if group == "" {
		return counts, nil
	}

	err := s.groupStatuses(ctx, s.k.groupSchedules(group), s.k.schedule, group, func(st string) {
		counts[domain.ScheduleStatus(int(parseInt(st)))]++
	})

	return counts, err
}

// GroupJobCounts counts the group's jobs by status, reading
// each one's: O(group size). Statuses are decoded as parseJob
// does, so a job waiting for its run time is pending.
func (s *Storage) GroupJobCounts(ctx context.Context, group string) (map[domain.JobStatus]int64, error) {
	counts := map[domain.JobStatus]int64{}
	if group == "" {
		return counts, nil
	}

	err := s.groupStatuses(ctx, s.k.groupJobs(group), s.k.job, group, func(st string) {
		counts[domain.ParseJobStatus(st)]++
	})

	return counts, err
}

// listGroupSchedules returns the group's schedules matching
// matches, reading every member: O(group size).
func (s *Storage) listGroupSchedules(ctx context.Context, group string, matches func(*domain.JobSchedule) bool) ([]*domain.JobSchedule, error) {
	ids, err := s.rdb.ZRange(ctx, s.k.groupSchedules(group), 0, -1).Result()
	if err != nil {
		return nil, err
	}

	var result []*domain.JobSchedule
	for chunk := range slices.Chunk(ids, groupPage) {
		schs, err := s.LoadSchedules(ctx, chunk)
		if err != nil {
			return nil, err
		}
		for _, sch := range schs {
			if sch.Group == group && matches(sch) {
				result = append(result, sch)
			}
		}
	}

	return result, nil
}
