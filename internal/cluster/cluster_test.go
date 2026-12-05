package cluster

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakeStore struct {
	members []string
	ttls    []time.Duration
	left    int // history records left to purge
	failAt  int // PurgeHistory call that fails, 0 for none
	calls   int
}

func (f *fakeStore) Heartbeat(_ context.Context, _ string, ttl time.Duration) ([]string, error) {
	f.ttls = append(f.ttls, ttl)
	return f.members, nil
}

func (f *fakeStore) PurgeHistory(_ context.Context, _ time.Time, limit int) (int, error) {
	f.calls++
	if f.calls == f.failAt {
		return 0, errors.New("boom")
	}
	n := min(f.left, limit)
	f.left -= n
	return n, nil
}

type fakeScheduler struct{ shards []int }

func (f *fakeScheduler) SetShards(shards []int) bool {
	changed := len(shards) != len(f.shards)
	f.shards = shards
	return changed
}

func TestMembership(t *testing.T) {
	store := &fakeStore{members: []string{"a", "b"}}
	sched := &fakeScheduler{}
	m := Membership{Store: store, Scheduler: sched, InstanceID: "a", Interval: time.Second}

	j, err := m.Join(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !j.Changed || j.Members != 2 || j.Shards != len(sched.shards) || j.Shards == 0 {
		t.Fatalf("first join = %+v, shards set %d", j, len(sched.shards))
	}
	if j, _ = m.Join(context.Background()); j.Changed {
		t.Fatal("same membership reported as changed")
	}
	if err := m.Leave(context.Background()); err != nil {
		t.Fatal(err)
	}
	if want := []time.Duration{3 * time.Second, 3 * time.Second, 0}; !equal(store.ttls, want) {
		t.Fatalf("heartbeat TTLs = %v, want %v", store.ttls, want)
	}
}

func TestPurge(t *testing.T) {
	store := &fakeStore{left: 2*PurgeBatch + 10}
	n, err := Purge(context.Background(), store, time.Hour)
	if err != nil || n != 2*PurgeBatch+10 || store.calls != 3 {
		t.Fatalf("purge = %d, %v after %d calls", n, err, store.calls)
	}

	store = &fakeStore{left: 3 * PurgeBatch, failAt: 2}
	if n, err := Purge(context.Background(), store, time.Hour); err == nil || n != PurgeBatch {
		t.Fatalf("failing purge = %d, %v; want %d and an error", n, err, PurgeBatch)
	}
}

func equal(a, b []time.Duration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
