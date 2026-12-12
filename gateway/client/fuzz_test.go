package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/domain"
)

// onWire is a header value as the NATS client writes it: trimmed,
// with CR and LF turned into spaces (nats.go writeHeaderValue).
func onWire(v string) string {
	return strings.NewReplacer("\r", " ", "\n", " ").Replace(textproto.TrimString(v))
}

// validKey is a header name nats.go encodes (isHeaderKeyValid).
func validKey(k string) bool {
	if k == "" {
		return false
	}
	for i := 0; i < len(k); i++ {
		if c := k[i]; c < '!' || c > '~' || c == ':' {
			return false
		}
	}
	return true
}

// wire fails unless m reaches the scheduler as built.
func wire(t testing.TB, m *nats.Msg) {
	t.Helper()
	for k, vs := range m.Header {
		if !validKey(k) {
			t.Fatalf("published header name %q: NATS refuses it", k)
		}
		for _, v := range vs {
			if onWire(v) != v {
				t.Fatalf("published %s %q: the wire changes it to %q", k, v, onWire(v))
			}
		}
	}
}

// outcome is what a change did, comparable across transports.
type outcome struct {
	ok     bool
	effect string
	err    error
}

func (o outcome) String() string {
	if o.ok {
		return "ok " + o.effect
	}
	return fmt.Sprintf("refused (%v)", o.err)
}

// fuzzPair is two hydra-schedulers fed the same inputs, one over
// HTTP and one over NATS: with the same history, they must answer
// the same.
type fuzzPair struct {
	http, nats *harness
	lastMsg    *nats.Msg
}

func newFuzzPair(t testing.TB) *fuzzPair {
	p := &fuzzPair{http: newHarness(t), nats: newHarness(t)}
	inner := p.nats.nats.publish
	p.nats.nats.publish = func(ctx context.Context, m *nats.Msg) error {
		p.lastMsg = m
		return inner(ctx, m)
	}
	return p
}

// do runs call on both and checks they agree. A schedule that
// already finished on either (it fired its last) answers by how
// fast each fired, so then it reports timing and checks nothing.
func (p *fuzzPair) do(t *testing.T, queue, id, what string, call func(s *Scheduler) (Result, error)) (h, n outcome, timing bool) {
	t.Helper()
	r, err := call(p.http.http)
	h = outcome{ok: err == nil, effect: r.Effect, err: err}

	p.lastMsg, p.nats.last = nil, bridge.Result{}
	r, err = call(p.nats.nats)
	if err != nil {
		var e *Error
		if !errors.As(err, &e) || e.Status != 0 || !errors.Is(err, ErrInvalid) {
			t.Fatalf("%s: over nats refused with %T %v, want a local ErrInvalid", what, err, err)
		}
		if p.lastMsg != nil {
			t.Fatalf("%s: refused, yet published", what)
		}
		n = outcome{err: err}
	} else {
		if r.Effect != EffectAccepted || p.lastMsg == nil {
			t.Fatalf("%s: over nats %+v, published %v", what, r, p.lastMsg != nil)
		}
		wire(t, p.lastMsg)
		res := p.nats.last
		n = outcome{ok: res.Outcome == bridge.Ack && res.Effect != bridge.EffectIgnored && res.Effect != bridge.EffectStale, effect: string(res.Effect), err: res.Err}
	}

	// What one stores, the other does. Only a value the NATS wire
	// would change may be refused there alone.
	switch {
	case h.ok && n.ok && h.effect != n.effect,
		h.ok && !n.ok && !wireRefusal(n.err),
		!h.ok && n.ok:
		if p.finished(queue, id) {
			return h, n, true
		}
		t.Fatalf("%s: http %s, nats %s", what, h, n)
	}
	return h, n, false
}

// finished reports whether either stores id finished.
func (p *fuzzPair) finished(queue, id string) bool {
	for _, h := range []*harness{p.http, p.nats} {
		if s, err := h.store.LoadSchedule(context.Background(), queue+"|"+id); err == nil && s.Status == domain.ScheduleFinished {
			return true
		}
	}
	return false
}

// same fails unless both store id alike, or neither does.
func (p *fuzzPair) same(t *testing.T, queue, id, after string) {
	t.Helper()
	a, errA := p.http.store.LoadSchedule(context.Background(), queue+"|"+id)
	b, errB := p.nats.store.LoadSchedule(context.Background(), queue+"|"+id)
	if (errA == nil) != (errB == nil) {
		t.Fatalf("after %s: http has it %v (%v), nats %v (%v)", after, errA == nil, errA, errB == nil, errB)
	}
	if errA == nil {
		if ca, cb := clean(a), clean(b); ca != cb {
			t.Fatalf("after %s, stored differently:\nhttp %s\nnats %s", after, ca, cb)
		}
	}
}

// wireRefusal reports a refusal of a value NATS cannot carry.
func wireRefusal(err error) bool {
	var e *Error
	return errors.As(err, &e) && strings.Contains(e.Message, "NATS header")
}

// clean leaves out of a stored schedule what differs by
// processing: times, random jitter, event ids and traces.
func clean(s *domain.JobSchedule) string {
	c := *s
	c.CreatedAt, c.UpdatedAt, c.Version, c.NextRunAt, c.LastRunAt = time.Time{}, time.Time{}, 0, nil, nil
	c.GeneratedJobs = 0 // whether one fired yet
	if c.Status == domain.ScheduleFinished {
		c.Status = domain.ScheduleActive // finished by firing: a matter of time
	}
	if len(c.Data) == 0 {
		c.Data = nil // no data: an empty body either way
	}
	c.Rule.Offset = 0
	if c.Rule.Type != domain.ScheduleOnce {
		c.Rule.StartAt = nil // anchored on when each was processed
	}
	c.Metadata = map[string]string{}
	for k, v := range s.Metadata {
		switch {
		case k == "bridge.jitter", k == "bridge.headers", k == "bridge.fingerprint",
			strings.Contains(k, "trace"), strings.HasSuffix(k, "_at"): // when and by which event
		default:
			c.Metadata[k] = v
		}
	}
	return mustJSON(c)
}

var ruleTypes = []string{ScheduleTypeCron, ScheduleTypeRRule, ScheduleTypeInterval, ScheduleTypeOnce}

// FuzzTransportParity sends the same schedule, then the same
// changes, over HTTP and over NATS, from any bytes in the fields
// a producer controls. Both schedulers must answer alike and
// store the same, and NATS must carry every value as sent.
func FuzzTransportParity(f *testing.F) {
	f.Add("a", uint8(0), "0 9 * * *", "America/Santiago", "g", []byte(`{"n":1}`), "", "", "", "", uint8(2), 3, 9, int64(-600), int64(60), int64(0), int64(0))
	f.Add("b", uint8(1), "FREQ=DAILY;COUNT=3", "", "", []byte{0, 1}, "application/octet-stream", "com.acme", "/src", "out.x", uint8(0), 0, 0, int64(0), int64(0), int64(0), int64(0))
	f.Add("c", uint8(2), "", "", "t", []byte("x"), "text/plain", "", "", "", uint8(1), 0, 0, int64(0), int64(0), int64(5400e9), int64(0))
	f.Add("d", uint8(3), "", "UTC", "", []byte(nil), "", "", "", "", uint8(1), 0, 0, int64(0), int64(0), int64(0), int64(1950000000))
	f.Add(" e", uint8(0), "* * * * *", "", " g", []byte(nil), "", " t", "", "", uint8(0), 0, 0, int64(0), int64(0), int64(0), int64(0))
	f.Add("f\nX-Evil: 1", uint8(0), "* * * * *\r\nce-recurrenceaction: delete", "", "", []byte(nil), "", "", "", "", uint8(0), 0, 0, int64(0), int64(0), int64(0), int64(0))
	f.Add("g#1", uint8(4), "", "", "a|b", []byte(nil), "", "", "", "schedule.loop", uint8(9), -1, -1, int64(0), int64(-1), int64(-1), int64(-1))
	f.Add("h", uint8(0), "0 9 * * *", "Local", "", []byte(`[]`), "application/json; charset=utf-8", "", "", "", uint8(0), 0, 0, int64(0), int64(0), int64(0), int64(0))
	f.Add("i", uint8(0), "0 9 * * *", "", "", []byte(`{}`), "", "type\twith tab", "src ", "", uint8(0), 0, 0, int64(0), int64(0), int64(0), int64(0))
	// What fuzzing found: values one transport alone takes.
	f.Add("j", uint8(3), "", "", "*", []byte(nil), "", "", "", "", uint8(1), 0, 0, int64(0), int64(0), int64(0), int64(0))                 // a wildcard group
	f.Add("k", uint8(0), "0 0 1 1 0", "", "\x80", []byte("0"), "", "", "", "", uint8(2), 3, 9, int64(-600), int64(60), int64(0), int64(0)) // not UTF-8
	f.Add("l", uint8(2), "", "", "", []byte("0"), "\x00", "", "", "", uint8(1), 0, 0, int64(0), int64(0), int64(5400e9), int64(0))         // a content type no header carries
	f.Add(".", uint8(3), "0", "0", "", []byte(nil), "", "", "", "", uint8(1), 0, 0, int64(0), int64(50), int64(0), int64(0))               // ids no path can name
	f.Add("/", uint8(0), "0 9 * * *", "", "", []byte(nil), "", "", "", "", uint8(0), 0, 0, int64(0), int64(0), int64(0), int64(0))
	f.Add("m", uint8(1), "FREQ=DAILY;COUNT=1", "", "", []byte{0, 1}, "application/octet-stream", "com.acme", "", "0", uint8(0), 46, 0, int64(0), int64(0), int64(0), int64(0)) // finishes at once

	p := newFuzzPair(f)
	var round int
	f.Fuzz(func(t *testing.T, id string, typ uint8, expr, tz, group string, data []byte, contentType, evType, source, target string,
		misfire uint8, priority, maxJobs int, offsetSec, jitterSec, interval, onceUnix int64) {
		if len(data) > 1<<16 {
			data = data[:1<<16]
		}
		// A queue per round: no id carries history from another
		// (revisions outlive a removal).
		round++
		q := fmt.Sprintf("fuzz%d", round)
		rule := ScheduleRule{Type: "bogus", Expression: expr, Timezone: tz, Offset: time.Duration(offsetSec) * time.Second}
		if int(typ) < len(ruleTypes) {
			rule.Type = ruleTypes[typ]
		}
		switch rule.Type {
		case ScheduleTypeInterval:
			rule.Interval = time.Duration(interval)
		case ScheduleTypeOnce:
			// Ahead, so it has not fired before the changes below.
			at := time.Now().Add(time.Hour + time.Duration(onceUnix%(10*365*24*3600)).Abs()*time.Second).Truncate(time.Second)
			rule.StartAt = &at
		}
		js := JobSchedule{ID: id, Rule: rule, Data: data, ContentType: contentType, MisfirePolicy: MisfirePolicy(misfire % 4),
			Priority: priority, MaxJobs: maxJobs, Group: group, Type: evType, Source: source, Target: target,
			Jitter: time.Duration(jitterSec) * time.Second}

		// A value NATS cannot carry is refused there alone: only
		// HTTP changed, so the rest of the round is skipped.
		parted := func(h, n outcome, timing bool) bool { return timing || h.ok && !n.ok }

		if parted(p.do(t, q, id, "upsert", func(s *Scheduler) (Result, error) { return s.UpsertSchedule(t.Context(), q, js) })) {
			return
		}
		if !p.finished(q, id) {
			p.same(t, q, id, "upsert")
		}

		// The changes of that id, and of its group.
		for _, step := range []struct {
			name string
			call func(s *Scheduler) (Result, error)
		}{
			{"pause", func(s *Scheduler) (Result, error) { return s.PauseSchedule(t.Context(), q, id) }},
			{"patch", func(s *Scheduler) (Result, error) {
				return s.ChangeScheduleData(t.Context(), q, id, DataChange{Op: DataPatch, Data: []byte(`{"k":1}`)})
			}},
			{"put", func(s *Scheduler) (Result, error) {
				return s.ChangeScheduleData(t.Context(), q, id, DataChange{Op: DataPut, Data: data, ContentType: contentType})
			}},
			{"rollback", func(s *Scheduler) (Result, error) {
				return s.ChangeScheduleData(t.Context(), q, id, DataChange{Op: DataRollback})
			}},
			{"resume group", func(s *Scheduler) (Result, error) { return s.ResumeGroup(t.Context(), q, group) }},
			{"remove", func(s *Scheduler) (Result, error) { return s.RemoveSchedule(t.Context(), q, id) }},
		} {
			if parted(p.do(t, q, id, step.name, step.call)) {
				return
			}
			if !p.finished(q, id) {
				p.same(t, q, id, step.name)
			}
		}
	})
}

// FuzzNATSDefinition publishes arbitrary events over NATS: the
// client refuses what it must, carries the rest unchanged, and
// the scheduler handles whatever it is sent.
func FuzzNATSDefinition(f *testing.F) {
	f.Add("e1", "/src", "com.acme", "note", "año 100%", "a", "interval", "PT1H", "application/json", []byte(`{"n":1}`))
	f.Add("e2", "s", "t", "Bad Name", "v", "a", "cron", "* * * * *", "", []byte(nil))
	f.Add("e3", " s", "t\r\n", "x", "v\nce-recurrenceaction: delete", "a\n", "once", "", "", []byte(nil))
	f.Add("", "", "", "", "", "", "", "", "", []byte(nil))
	f.Add("e4", "s", "t", "recurrenceaction", "delete", "a", "", "", "", []byte(nil))
	f.Add("e5", "s", "t", "data_base64", "x", "a", "cron", "0 0 * * *", "text/plain", []byte("hi"))
	f.Add("e6", "s", "t", "Nats-Msg-Id", "dup", "a", "cron", "0 0 * * *", "", []byte(nil))

	h := newHarness(f)
	var published *nats.Msg
	inner := h.nats.publish
	h.nats.publish = func(ctx context.Context, m *nats.Msg) error {
		published = m
		return inner(ctx, m)
	}
	f.Fuzz(func(t *testing.T, id, source, typ, ext, extValue, recID, recType, rule, contentType string, data []byte) {
		if len(data) > 1<<16 {
			data = data[:1<<16]
		}
		d := Definition{ID: id, Source: source, Type: typ, DataContentType: contentType, Data: data,
			Extensions: map[string]string{ext: extValue, "recurrenceid": recID, "recurrencetype": recType, "recurrencerule": rule}}
		published = nil
		r, err := h.nats.SendDefinition(t.Context(), "fuzz", d)
		if err != nil {
			if !errors.Is(err, ErrInvalid) || published != nil {
				t.Fatalf("refused with %v, published %v", err, published != nil)
			}
			return
		}
		if r.Effect != EffectAccepted || published == nil {
			t.Fatalf("accepted %+v, published %v", r, published != nil)
		}
		wire(t, published)
		if got := published.Header.Get("ce-id"); got != id {
			t.Fatalf("ce-id %q, sent %q", got, id)
		}
	})
}

func headerValue(v string) bool {
	for i := 0; i < len(v); i++ {
		if c := v[i]; c < ' ' && c != '\t' || c == 0x7f {
			return false
		}
	}
	return v == textproto.TrimString(v)
}

// FuzzGatewayAnswer feeds the client any answer: an error is
// always an *Error with a code, and only "200 pong" is a gateway.
func FuzzGatewayAnswer(f *testing.F) {
	f.Add(200, "text/plain", "pong", "")
	f.Add(200, "text/plain", "pong\n", "")
	f.Add(503, "application/json", `{"error":"down","code":"unavailable"}`, "7")
	f.Add(429, "application/json", `{"code":`, "Wed, 21 Oct 2015 07:28:00 GMT")
	f.Add(404, "text/html", "<h1>nope</h1>", "-5")
	f.Add(500, "application/json; charset=utf-8", `{"error":"x","code":"","field":"f"}`, "99999999999999999999")
	f.Add(302, "", "", "")
	f.Add(500, "", "0", "99999999999999999999") // past a Duration: found by fuzzing
	f.Add(503, "", "", "9223372036854775807")
	f.Fuzz(func(t *testing.T, status int, contentType, body, retryAfter string) {
		if status < 200 || status > 599 {
			status = 200 + (status%400+400)%400
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Only values HTTP/1.1 carries: others break the answer.
			if contentType != "" && headerValue(contentType) {
				w.Header()["Content-Type"] = []string{contentType}
			}
			if retryAfter != "" && headerValue(retryAfter) {
				w.Header()["Retry-After"] = []string{retryAfter}
			}
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}))
		defer srv.Close()

		s := &Scheduler{base: srv.URL, hc: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, now: time.Now, pingWait: 0}
		if err := s.pingOnce(t.Context()); (err == nil) != (status == 200 && body == "pong") {
			t.Fatalf("ping %d %q: %v", status, body, err)
		}

		s.transport = TransportHTTP
		_, err := s.GetSchedule(t.Context(), "q", "a")
		var e *Error
		var broken *url.Error
		switch {
		case errors.As(err, &broken):
			// Not an answer: a header HTTP cannot carry broke it.
		case status >= 400 && (!errors.As(err, &e) || e.Code == "" || e.Status != status || e.RetryAfter < 0):
			t.Fatalf("%d %q: %#v", status, body, err)
		}
	})
}
