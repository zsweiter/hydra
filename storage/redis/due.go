package redis

import (
	"cmp"
	"context"
	"errors"

	"slices"

	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

// dueMatches reports whether a schedule read back for a window
// load still matches q: the indexes are read before the hashes,
// which may have changed meanwhile.
func dueMatches(sch *domain.JobSchedule, q storage.DueQuery) bool {
	return sch != nil && sch.Status == domain.ScheduleActive &&
		(sch.NextRunAt == nil || !sch.NextRunAt.After(q.Before)) &&
		(q.After.IsZero() || (sch.NextRunAt != nil && sch.NextRunAt.After(q.After)))
}

func sortDue(result []*domain.JobSchedule) {
	slices.SortFunc(result, func(a, b *domain.JobSchedule) int {
		if c := cmp.Compare(millisOrZero(a.NextRunAt), millisOrZero(b.NextRunAt)); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
}

func (s *Storage) LoadDueSchedules(ctx context.Context, q storage.DueQuery) ([]*domain.JobSchedule, error) {
	var owned *[domain.ShardCount]bool
	shards := q.Shards
	if shards == nil {
		shards = make([]int, domain.ShardCount)
		for i := range shards {
			shards[i] = i
		}
	} else {
		if len(shards) == 0 {
			return nil, nil // no shard owned
		}
		owned = new([domain.ShardCount]bool)
		for _, sh := range shards {
			owned[sh] = true
		}
	}

	if !q.ChangedSince.IsZero() {
		// Few schedules change between syncs: read them from the
		// changed index rather than the whole window.
		ids, err := s.changedSince(ctx, q.ChangedSince)
		if err != nil {
			return nil, err
		}
		if owned != nil {
			ids = slices.DeleteFunc(ids, func(id string) bool { return !owned[domain.ScheduleShard(id)] })
		}
		return s.loadDue(ctx, ids, q)
	}

	lo := "-inf"
	if !q.After.IsZero() {
		lo = "(" + strconv.FormatInt(q.After.UnixMilli(), 10)
	}
	cur := &dueCursor{
		min:   lo,
		max:   strconv.FormatInt(q.Before.UnixMilli(), 10),
		after: !q.After.IsZero(),
		seen:  make(map[string]struct{}),
	}
	cur.shards = make([]shardRange, len(shards))
	for i, sh := range shards {
		cur.shards[i].key = s.k.due(sh)
	}

	if q.Limit <= 0 {
		// The whole window: every shard in full.
		ids, _, err := cur.next(ctx, s.rdb, -1)
		if err != nil {
			return nil, err
		}
		return s.loadDue(ctx, ids, q)
	}

	// Each shard index is sorted by (NextRunAt, ID): merge them
	// and read only the first Limit hashes, plus a little slack
	// for index entries the hashes no longer match.
	slack := q.Limit/64 + 1
	cur.per = int64(min(q.Limit+slack, max(16, 2*(q.Limit+slack)/len(shards)+1), maxDuePage))
	result := make([]*domain.JobSchedule, 0, q.Limit+slack)
	for len(result) < q.Limit {
		ids, exhausted, err := cur.next(ctx, s.rdb, q.Limit-len(result)+slack)
		if err != nil {
			return nil, err
		}
		schs, err := s.hmgetSchedules(ctx, ids, lightFields)
		if err != nil {
			return nil, err
		}
		for _, sch := range schs {
			if dueMatches(sch, q) {
				result = append(result, sch)
			}
		}
		if exhausted {
			break
		}
		// Index entries were skipped: read further ahead next
		// time, in case many more are stale.
		slack *= 2
	}

	sortDue(result)
	return page(result, 0, q.Limit), nil
}

// loadDue reads the given schedules without payload and keeps
// those matching q, earliest first, up to q.Limit.
func (s *Storage) loadDue(ctx context.Context, ids []string, q storage.DueQuery) ([]*domain.JobSchedule, error) {
	// In chunks: a pipeline of a million reads outlasts the
	// write timeout, and only the due ones are kept.
	var result []*domain.JobSchedule
	for chunk := range slices.Chunk(ids, changedPage) {
		schs, err := s.hmgetSchedules(ctx, chunk, lightFields)
		if err != nil {
			return nil, err
		}
		for _, sch := range schs {
			if dueMatches(sch, q) {
				result = append(result, sch)
			}
		}
	}
	sortDue(result)
	return page(result, 0, q.Limit), nil
}

// changedPage is how many changed schedules are read at once.
const changedPage = 4096

// changedSince returns the IDs in the changed index saved after
// since. After a bulk import every schedule changed: the index
// is read in pages, so no reply grows with it, by score rather
// than by offset, so a schedule saved again meanwhile (moved to
// the end) does not shift the rest past the cursor.
func (s *Storage) changedSince(ctx context.Context, since time.Time) ([]string, error) {
	var ids []string
	seen := make(map[string]struct{})
	add := func(zs []redis.Z) {
		for _, z := range zs {
			id := z.Member.(string)
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				ids = append(ids, id)
			}
		}
	}
	min := "(" + strconv.FormatInt(since.UnixMilli(), 10)
	for {
		zs, err := s.rdb.ZRangeArgsWithScores(ctx, redis.ZRangeArgs{
			Key: s.k.changed(), ByScore: true, Start: min, Stop: "+inf", Count: changedPage,
		}).Result()
		if err != nil {
			return nil, err
		}
		add(zs)
		if len(zs) < changedPage {
			return ids, nil
		}
		last := strconv.FormatFloat(zs[len(zs)-1].Score, 'f', -1, 64)
		if zs[0].Score == zs[len(zs)-1].Score {
			// A whole page saved in the same millisecond: read
			// that millisecond by offset, then go past it.
			for off := int64(changedPage); ; off += changedPage {
				more, err := s.rdb.ZRangeArgsWithScores(ctx, redis.ZRangeArgs{
					Key: s.k.changed(), ByScore: true, Start: last, Stop: last, Offset: off, Count: changedPage,
				}).Result()
				if err != nil {
					return nil, err
				}
				add(more)
				if len(more) < changedPage {
					break
				}
			}
			min = "(" + last
			continue
		}
		min = last // the last millisecond again: some of it may be past the page
	}
}

// maxDuePage bounds the entries read from one shard in one
// round (Dragonfly rejects a LIMIT count beyond int32).
const maxDuePage = 1 << 15

// dueEntry is one member of a due index.
type dueEntry struct {
	score float64
	id    string
}

func compareDue(a, b dueEntry) int {
	if c := cmp.Compare(a.score, b.score); c != 0 {
		return c
	}
	return strings.Compare(a.id, b.id)
}

// shardRange is the part of one shard's due index read so far.
type shardRange struct {
	key     string
	items   []dueEntry // read, not yet returned
	last    dueEntry   // the last entry read
	fetched int64      // entries read: the offset of the next read
	started bool
	done    bool // nothing left to read
}

// dueCursor walks the due indexes of several shards in global
// (NextRunAt, ID) order, the order Redis itself sorts each
// sorted set in. It reads each shard a page at a time, and only
// the shards whose next entries could still come before the
// ones returned.
type dueCursor struct {
	min, max string
	after    bool  // leave out unset NextRunAt (score 0)
	per      int64 // entries read per shard and round
	shards   []shardRange
	seen     map[string]struct{}
}

// next returns the IDs of up to n further entries (all when n
// < 0), and whether every index has been read to the end.
func (c *dueCursor) next(ctx context.Context, rdb redis.UniversalClient, n int) ([]string, bool, error) {
	type ref struct {
		dueEntry
		shard int
	}
	var all []ref
	for {
		all = all[:0]
		for i := range c.shards {
			for _, e := range c.shards[i].items {
				all = append(all, ref{e, i})
			}
		}

		// Read more from the shards not read to the end whose
		// last entry read comes before the n-th entry: their
		// unread entries might belong in the first n.
		var fetch []int
		if n < 0 || len(all) < n {
			for i := range c.shards {
				if !c.shards[i].done {
					fetch = append(fetch, i)
				}
			}
		} else {
			slices.SortFunc(all, func(a, b ref) int { return compareDue(a.dueEntry, b.dueEntry) })
			nth := all[n-1].dueEntry
			for i := range c.shards {
				sr := &c.shards[i]
				if !sr.done && (!sr.started || compareDue(sr.last, nth) < 0) {
					fetch = append(fetch, i)
				}
			}
		}
		if len(fetch) == 0 {
			break
		}
		if err := c.fetch(ctx, rdb, fetch, n < 0); err != nil {
			return nil, false, err
		}
	}

	slices.SortFunc(all, func(a, b ref) int { return compareDue(a.dueEntry, b.dueEntry) })
	if n >= 0 && len(all) > n {
		all = all[:n]
	}
	// Each shard's items are sorted, so the entries taken are a
	// prefix of each.
	taken := make([]int, len(c.shards))
	ids := make([]string, 0, len(all))
	for _, r := range all {
		taken[r.shard]++
		if _, dup := c.seen[r.id]; dup {
			// Read twice: the index changed between two pages.
			continue
		}
		c.seen[r.id] = struct{}{}
		ids = append(ids, r.id)
	}

	exhausted := true
	for i := range c.shards {
		sr := &c.shards[i]
		sr.items = sr.items[taken[i]:]
		if len(sr.items) > 0 || !sr.done {
			exhausted = false
		}
	}
	return ids, exhausted, nil
}

// fetch reads the next page of the given shards, in one
// pipeline, or their whole remaining range when all is set.
func (c *dueCursor) fetch(ctx context.Context, rdb redis.UniversalClient, shards []int, all bool) error {
	count := c.per
	if all {
		count = 0
	}

	pipe := rdb.Pipeline()
	cmds := make([]*redis.ZSliceCmd, len(shards))
	for i, sh := range shards {
		sr := &c.shards[sh]
		cmds[i] = pipe.ZRangeByScoreWithScores(ctx, sr.key, &redis.ZRangeBy{
			Min: c.min, Max: c.max, Offset: sr.fetched, Count: count,
		})
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return err
	}

	for i, sh := range shards {
		sr := &c.shards[sh]
		zs := cmds[i].Val()
		sr.started = true
		sr.fetched += int64(len(zs))
		sr.done = all || int64(len(zs)) < count
		for _, z := range zs {
			e := dueEntry{score: z.Score, id: z.Member.(string)}
			sr.last = e
			// An unset NextRunAt is scored 0: not "after".
			if c.after && z.Score <= 0 {
				continue
			}
			sr.items = append(sr.items, e)
		}
	}

	// Read deeper next time, should these pages not suffice.
	c.per = min(2*c.per, maxDuePage)
	return nil
}
