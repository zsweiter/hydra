package httpgateway

import (
	"bytes"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"
)

// Metrics counts the gateway's requests by route and status.
type Metrics struct {
	mu       sync.Mutex
	requests map[routeCode]int64
	seconds  map[string]*latency
}

type routeCode struct {
	route string
	code  int
}

type latency struct {
	count int64
	sum   float64
}

func newMetrics() *Metrics {
	return &Metrics{requests: map[routeCode]int64{}, seconds: map[string]*latency{}}
}

func (m *Metrics) observe(route string, code int, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests[routeCode{route, code}]++
	l := m.seconds[route]
	if l == nil {
		l = &latency{}
		m.seconds[route] = l
	}

	l.count++
	l.sum += d.Seconds()
}

// Requests returns how many requests route answered with code.
func (m *Metrics) Requests(route string, code int) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.requests[routeCode{route, code}]
}

// WriteMetrics writes the metrics in the Prometheus text format:
// hydra_gateway_requests_total{route,code} and
// hydra_gateway_request_seconds{route} (sum and count).
func (m *Metrics) WriteMetrics(w io.Writer) {
	// Built whole, so the one write to w is the only one that
	// can fail, and the caller has nothing to do about it.
	var buf bytes.Buffer
	m.mu.Lock()
	defer m.mu.Unlock()

	fmt.Fprintln(&buf, "# HELP hydra_gateway_requests_total Gateway requests by route and status.")
	fmt.Fprintln(&buf, "# TYPE hydra_gateway_requests_total counter")
	keys := slices.SortedFunc(maps.Keys(m.requests), func(a, b routeCode) int {
		if a.route != b.route {
			if a.route < b.route {
				return -1
			}
			return 1
		}
		return a.code - b.code
	})

	for _, k := range keys {
		fmt.Fprintf(&buf, "hydra_gateway_requests_total{route=%s,code=\"%d\"} %d\n", strconv.Quote(k.route), k.code, m.requests[k])
	}

	fmt.Fprintln(&buf, "# HELP hydra_gateway_request_seconds Time to answer gateway requests by route.")
	fmt.Fprintln(&buf, "# TYPE hydra_gateway_request_seconds summary")
	for _, route := range slices.Sorted(maps.Keys(m.seconds)) {
		l := m.seconds[route]
		fmt.Fprintf(&buf, "hydra_gateway_request_seconds_sum{route=%s} %g\n", strconv.Quote(route), l.sum)
		fmt.Fprintf(&buf, "hydra_gateway_request_seconds_count{route=%s} %d\n", strconv.Quote(route), l.count)
	}
	_, _ = w.Write(buf.Bytes())
}
