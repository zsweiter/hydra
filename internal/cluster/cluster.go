// Package cluster holds what every instance sharing a store
// runs besides the scheduler: membership, which decides the
// shards each instance fires, and the purge of old history.
// Both the queue (package hydra) and the broker scheduler
// (package scheduling) use it.
package cluster

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

// Store is the part of the schedule store this package uses.
type Store interface {
	Heartbeat(ctx context.Context, instanceID string, ttl time.Duration) ([]string, error)
	PurgeHistory(ctx context.Context, before time.Time, limit int) (int, error)
}

var _ Store = storage.ScheduleStore(nil)

// ShardSetter is the scheduler, as far as membership goes.
type ShardSetter interface {
	// SetShards sets the shards to fire and reports whether
	// they changed.
	SetShards(shards []int) bool
}

// Membership is that of one instance.
type Membership struct {
	Store      Store
	Scheduler  ShardSetter
	InstanceID string
	// Interval between renewals; a member silent for three is
	// gone.
	Interval time.Duration
}

// Joined is the outcome of one renewal.
type Joined struct {
	Members int
	Shards  int
	// Changed reports whether this instance's shards moved.
	Changed bool
}

// Join renews the membership and takes this instance's share of
// the shards. While membership changes, two instances may
// briefly own a shard; the atomic claim keeps each occurrence
// unique, and a shard owned by nobody is taken on the next
// renewal.
func (m Membership) Join(ctx context.Context) (Joined, error) {
	members, err := m.Store.Heartbeat(ctx, m.InstanceID, 3*m.Interval)
	if err != nil {
		return Joined{}, fmt.Errorf("cluster heartbeat: %w", err)
	}
	shards := domain.OwnedShards(m.InstanceID, members)
	return Joined{Members: len(members), Shards: len(shards), Changed: m.Scheduler.SetShards(shards)}, nil
}

// Leave ends the membership at once, so the others take over
// this instance's shards on their next renewal instead of after
// the heartbeat TTL.
func (m Membership) Leave(ctx context.Context) error {
	if _, err := m.Store.Heartbeat(ctx, m.InstanceID, 0); err != nil {
		return fmt.Errorf("leave cluster: %w", err)
	}
	return nil
}

// PurgeBatch is how many records a purge deletes per round
// trip, so it never holds the store for long.
const PurgeBatch = 1000

// PurgeInterval is how often history kept for ttl is purged.
func PurgeInterval(ttl time.Duration) time.Duration {
	return min(max(ttl/10, time.Second), 10*time.Minute)
}

// Purge deletes history older than ttl, in batches, and returns
// how many records it deleted. Every instance runs it;
// deletions are idempotent.
func Purge(ctx context.Context, store Store, ttl time.Duration) (int, error) {
	before := time.Now().Add(-ttl)
	total := 0
	for ctx.Err() == nil {
		n, err := store.PurgeHistory(ctx, before, PurgeBatch)
		total += n
		if err != nil {
			return total, fmt.Errorf("purge history: %w", err)
		}
		if n < PurgeBatch {
			break
		}
	}

	return total, nil
}

// Every runs fn every interval until ctx ends, on a goroutine
// tracked by wg.
func Every(ctx context.Context, wg *sync.WaitGroup, interval time.Duration, fn func()) {
	wg.Go(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				fn()
			}
		}
	})
}
