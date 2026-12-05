package domain

import "testing"

func FuzzShard(f *testing.F) {
	f.Add("abc", "m1", "m2")
	f.Fuzz(func(t *testing.T, id, a, b string) {
		if s := ScheduleShard(id); s < 0 || s >= 256 {
			t.Fatalf("shard %d", s)
		}
		if a == b {
			return
		}
		sa, sb := OwnedShards(a, []string{a, b}), OwnedShards(b, []string{b, a})
		if len(sa)+len(sb) != 256 {
			t.Fatalf("shards not partitioned: %d + %d", len(sa), len(sb))
		}
	})
}
