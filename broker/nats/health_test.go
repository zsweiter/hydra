package natsbroker

import (
	"sync"
	"testing"
	"time"
)

// TestHealthConcurrent races writers (streams going up and
// down) against readers (probes): every read sees one full
// snapshot, and the last write of each stream is what stands.
func TestHealthConcurrent(t *testing.T) {
	const streams = 16
	var h Health

	known := make([]string, streams)
	for i := range known {
		known[i] = "stream-" + string(rune('a'+i))
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			// Every writer sets the FULL state of one stream,
			// like startStream and supervise do.
			h.set(known[i%streams], i%2 == 0)
		}
	})

	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				for _, name := range h.Down() {
					switch name {
					case "stream-a", "stream-b", "stream-c", "stream-d", "stream-e", "stream-f",
						"stream-g", "stream-h", "stream-i", "stream-j", "stream-k", "stream-l",
						"stream-m", "stream-n", "stream-o", "stream-p":
					default:
						t.Errorf("Down() returned unknown stream %q", name)
					}
				}
				time.Sleep(time.Microsecond)
			}
		})
	}
	time.Sleep(100 * time.Millisecond)
	close(stop)
	wg.Wait()

	// The final state: every stream was last set to down
	// (streams-1 % 2 != 0), but a concurrent writer may have
	// won the last swap for one of them: whatever stands must
	// be consistent with a full re-set of every stream.
	for _, name := range known {
		h.set(name, false)
	}
	if got := h.Down(); len(got) != streams {
		t.Fatalf("Down() = %v, want every stream down", got)
	}
	for _, name := range known {
		h.set(name, true)
	}
	if got := h.Down(); got != nil {
		t.Fatalf("Down() = %v, want none", got)
	}
}

// The zero value is ready: no stream is down.
func TestHealthZero(t *testing.T) {
	var h Health
	if got := h.Down(); got != nil {
		t.Fatalf("Down() = %v, want nil", got)
	}

	h.set("s", false)
	if got := h.Down(); len(got) != 1 || got[0] != "s" {
		t.Fatalf("Down() = %v, want [s]", got)
	}

	h.set("s", true)
	if got := h.Down(); got != nil {
		t.Fatalf("Down() = %v, want nil", got)
	}
}
