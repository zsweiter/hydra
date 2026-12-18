package rule

import (
	"sync"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
)

func cacheKey(i int) ruleKey {
	return ruleKey{typ: domain.ScheduleCron, expr: "0 9 * * *" + time.Duration(i).String(), tz: "UTC"}
}

// TestCompileCacheConcurrent hammers get and put from many
// goroutines. The cache is a bounded heuristic: entries drop
// when generations roll over (promotions count toward the
// bound too), so nothing a put returns is a promise — what
// the test pins is the part that must never break: a hit
// always returns the value put for that key, misses cost a
// recompile, and nothing tears under -race.
func TestCompileCacheConcurrent(t *testing.T) {
	c := newCompileCache()
	const goroutines, each = 8, 2000

	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			for i := range each {
				k := cacheKey(g*each + i)
				c.put(k, compiledStub(g*each+i))
				// A hit must be the value put for this key,
				// whatever the rollovers did meanwhile.
				if v, ok := c.get(k); ok && v.(stubSchedule).id != g*each+i {
					t.Errorf("get %d returned %v", g*each+i, v)
					return
				}
			}
		})
	}
	wg.Wait()

	// After the storm, every answer is still a correct one:
	// present with its own value, or absent.
	for i := 0; i < goroutines*each; i += 97 {
		if v, ok := c.get(cacheKey(i)); ok && v.(stubSchedule).id != i {
			t.Fatalf("get %d after the storm returned %v", i, v)
		}
	}
}

// TestCompileCacheRolloverPromotes fills past the size so the
// generations roll, then checks the oldest entries survive in
// prev through promotion.
func TestCompileCacheRolloverPromotes(t *testing.T) {
	c := newCompileCache()
	const n = compileCacheSize + 1000
	for i := range n {
		c.put(cacheKey(i), compiledStub(i))
	}

	// The oldest 1000 were pushed to prev: getting them
	// promotes them back and still returns them.
	for _, i := range []int{0, 1, 500, 999} {
		if v, ok := c.get(cacheKey(i)); !ok || v.(stubSchedule).id != i {
			t.Fatalf("get %d from prev: %v, %v", i, v, ok)
		}
	}
	// A miss is a miss.
	if _, ok := c.get(cacheKey(-1)); ok {
		t.Fatal("get of a never-put key succeeded")
	}
}

// compiledStub stands for a compiled schedule: it just carries
// an id to tell entries apart.
type stubSchedule struct{ id int }

func compiledStub(id int) domain.CompiledSchedule {
	return stubSchedule{id: id}
}

func (s stubSchedule) Next(after time.Time) (time.Time, bool) {
	return after.Add(time.Hour), true
}
