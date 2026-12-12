package redis

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
	"github.com/zsweiter/hydra/storage/storagetest"
)

func TestConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Storage { return newDB(t) })
}

// TestConformanceCluster runs the suite on a Redis Cluster
// named by REDIS_CLUSTER_ADDRS (comma-separated): every key of
// a prefix shares one hash slot, so the scripts and
// transactions are accepted.
func TestConformanceCluster(t *testing.T) {
	addrs := os.Getenv("REDIS_CLUSTER_ADDRS")
	if addrs == "" {
		t.Skip("REDIS_CLUSTER_ADDRS not set")
	}

	storagetest.Run(t, func(t *testing.T) storage.Storage {
		rdb := redis.NewClusterClient(&redis.ClusterOptions{Addrs: strings.Split(addrs, ",")})
		if err := rdb.Ping(context.Background()).Err(); err != nil {
			t.Skipf("cluster not available: %v", err)
		}

		t.Cleanup(func() {
			if err := rdb.Close(); err != nil {
				t.Error(err)
			}
		})
		// A prefix per test keeps tests apart without flushing.
		return Use(rdb, WithPrefix(fmt.Sprintf("hydra-test-%d", time.Now().UnixNano())))
	})
}

// A sync after a bulk import reads every changed schedule, in
// pages (more than two here, one of them a single millisecond),
// without one reply or pipeline per million.
func TestChangedSinceReadsAllPages(t *testing.T) {
	s := newDB(t)
	ctx := context.Background()
	since := time.Now().Add(-time.Second)
	next := time.Now().Add(30 * time.Second)
	sameMs := time.Now().Truncate(time.Millisecond)

	n := 2*changedPage + changedPage/2
	for i := range n {
		sch := domain.NewJobSchedule(fmt.Sprintf("c-%d", i), "c", nil, domain.NewIntervalScheduleRule(time.Hour))
		sch.Queue = "q"
		sch.NextRunAt = &next
		if err := s.SaveSchedule(ctx, &sch); err != nil {
			t.Fatal(err)
		}
		if i < changedPage+10 { // more than a page saved in one millisecond
			s.rdb.ZAdd(ctx, s.k.changed(), redis.Z{Score: float64(sameMs.UnixMilli()), Member: sch.ID})
		}
	}

	got, err := s.LoadDueSchedules(ctx, storage.DueQuery{Before: next.Add(time.Second), ChangedSince: since})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, sch := range got {
		if seen[sch.ID] {
			t.Fatalf("%s returned twice", sch.ID)
		}
		seen[sch.ID] = true
	}
	if len(seen) != n {
		t.Fatalf("%d changed schedules, want %d", len(seen), n)
	}
}
