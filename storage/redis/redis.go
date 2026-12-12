// Package redis implements storage.Storage using Redis, and
// the servers that speak its protocol: Valkey and Dragonfly.
//
// Every key starts with the prefix in braces, "{hydra}:" by
// default. The braces are a Redis Cluster hash tag: all keys of
// one prefix live in the same slot, so the multi-key scripts
// and transactions work on a cluster too. A deployment then
// lives on one shard of the cluster; separate deployments
// (WithPrefix) spread over the others.
//
// Data structures (P is the prefix):
//   - LIST P:q:{queue}:ready         — pending job IDs
//   - ZSET P:scheduled               — scheduled job IDs (score = runAt)
//   - HASH P:job:{id}                — job fields
//   - ZSET P:leases                  — leased job IDs (score = lease expiry)
//   - ZSET P:jobs:completed          — completed job IDs (score = updatedAt), for purging
//   - SET  P:queues                  — every queue name
//   - SET  P:queues:paused           — paused queue names
//   - HASH P:schedule:{id}           — schedule fields
//   - SET  P:schedules:active        — active and paused schedule IDs
//   - ZSET P:schedules:due:{n}       — active schedules of shard n (score = nextRunAt)
//   - ZSET P:schedules:changed       — active schedules (score = updatedAt), for syncs
//   - ZSET P:schedules:status:{s}    — finished/cancelled/archived history (score = updatedAt)
//   - ZSET P:schedule:{id}:jobs      — jobs of a schedule (score = createdAt)
//   - ZSET P:groups:schedules:{g}   — schedule IDs of group g (score 0, paged by ID)
//   - ZSET P:groups:jobs:{g}        — job IDs of group g (score = createdAt)
//   - ZSET P:instances               — live instances (score = heartbeat expiry)
//   - HASH P:dlq:{id}                — dead letter entry
//   - SET  P:dlq:index               — dead letter IDs
//
// Lua scripts only touch the keys they declare, as Dragonfly
// requires.
package redis

import (
	"context"

	"github.com/redis/go-redis/v9"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

type Options struct {
	Addr     string
	Password string
	Username string
	DB       int
	Prefix   string
}

// Option configures a Storage.
type Option func(*Storage)

// WithPrefix sets the key prefix (DefaultPrefix otherwise).
// Deployments sharing a server or cluster use distinct ones.
func WithPrefix(prefix string) Option {
	return func(s *Storage) {
		if prefix != "" {
			s.k = newKeys(prefix)
		}
	}
}

// Storage implements storage.Storage backed by Redis.
type Storage struct {
	rdb redis.UniversalClient
	k   *keys
}

var (
	_ storage.Storage               = (*Storage)(nil)
	_ storage.LightScheduleLoader   = (*Storage)(nil)
	_ storage.ScheduleBatchRemover  = (*Storage)(nil)
	_ storage.PendingJobDataUpdater = (*Storage)(nil)
	_ storage.RunningJobInterrupter = (*Storage)(nil)
)

// Use creates a storage on a client: a single server, a
// sentinel group or a cluster (redis.NewUniversalClient).
func Use(rdb redis.UniversalClient, opts ...Option) *Storage {
	s := &Storage{rdb: rdb, k: newKeys(DefaultPrefix)}
	for _, opt := range opts {
		opt(s)
	}

	return s
}

// Create new client based in redis conf
func New(opt *Options) *Storage {
	return Use(redis.NewClient(&redis.Options{
		Addr:     opt.Addr,
		DB:       opt.DB,
		Username: opt.Username,
		Password: opt.Password,
	}), WithPrefix(opt.Prefix))
}

func (s *Storage) Stats(ctx context.Context) (storage.Stats, error) {
	var st storage.Stats
	st.ReadyCount = make(map[domain.QueueName]int64)

	counts, err := s.readyCounts(ctx)
	if err != nil {
		return st, err
	}
	st.ReadyCount = counts

	st.ScheduledCount, _ = s.rdb.ZCard(ctx, s.k.scheduled()).Result()
	st.DLQCount, _ = s.rdb.SCard(ctx, s.k.dlqIndex()).Result()
	st.LeaseCount, _ = s.rdb.ZCard(ctx, s.k.leases()).Result()

	return st, nil
}

func (s *Storage) Close() error {
	return s.rdb.Close()
}
