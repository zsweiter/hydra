package httpgateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nkeys"
	"github.com/zsweiter/hydra"
	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/scheduling"
	"github.com/zsweiter/hydra/storage/memory"
)

// client sends requests to a gateway served by httptest.
type client struct {
	t    *testing.T
	srv  *httptest.Server
	auth func(*http.Request, []byte)
}

func serve(t *testing.T, g *Gateway) *client {
	t.Helper()
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	return &client{t: t, srv: srv}
}

// do sends a request and decodes the JSON answer into out (when
// not nil), returning the status.
func (c *client) do(method, path string, body any, out any, header ...string) int {
	c.t.Helper()
	var raw []byte
	switch b := body.(type) {
	case nil:
	case []byte:
		raw = b
	case string:
		raw = []byte(b)
	default:
		var err error
		if raw, err = json.Marshal(b); err != nil {
			c.t.Fatal(err)
		}
	}
	req, err := http.NewRequest(method, c.srv.URL+path, bytes.NewReader(raw))
	if err != nil {
		c.t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	if c.auth != nil {
		c.auth(req, raw)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			c.t.Error(err)
		}
	}()
	data, _ := io.ReadAll(resp.Body)
	if out != nil && len(data) > 0 {
		if err := json.Unmarshal(data, out); err != nil {
			c.t.Fatalf("%s %s: %d %s: %v", method, path, resp.StatusCode, data, err)
		}
	}
	return resp.StatusCode
}

// must sends a request that must answer status.
func (c *client) must(status int, method, path string, body any, out any, header ...string) {
	c.t.Helper()
	var raw json.RawMessage
	got := c.do(method, path, body, &raw, header...)
	if got != status {
		c.t.Fatalf("%s %s = %d %s, want %d", method, path, got, raw, status)
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			c.t.Fatal(err)
		}
	}
}

func startQueue(t *testing.T) hydra.Queue {
	t.Helper()
	q := hydra.New(hydra.Config{Storage: memory.New(), MinWorkers: 1, MaxWorkers: 2, BatchSize: 10, LeaseTTL: time.Minute, MaxRetries: 1})
	if err := q.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := q.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return q
}

func hourly(group string) ScheduleSpec {
	return ScheduleSpec{Rule: RuleSpec{Type: "interval", Expression: "PT1H"}, Data: json.RawMessage(`{"n":1}`), Group: group}
}

func TestNewRequiresAuth(t *testing.T) {
	if _, err := New(FromQueue(startQueue(t))); err == nil {
		t.Fatal("New without an authenticator nor WithInsecure succeeded")
	}
	if _, err := New(struct{}{}, WithInsecure()); err == nil {
		t.Fatal("New with a backend without capabilities succeeded")
	}
}

// The routes of an embedded queue, from definition to dead
// letters.
func TestQueueBackend(t *testing.T) {
	q := startQueue(t)
	g, err := New(FromQueue(q), WithInsecure(), WithBasePath("/hydra"))
	if err != nil {
		t.Fatal(err)
	}
	c := serve(t, g)
	const s = "/hydra/v1/queues/billing/schedules"

	var caps struct{ Capabilities []string }
	c.must(200, "GET", "/hydra/v1/capabilities", nil, &caps)
	if fmt.Sprint(caps.Capabilities) != "[schedules schedule_data groups jobs dead_letters]" {
		t.Fatalf("capabilities = %v", caps.Capabilities)
	}

	var o Outcome
	c.must(201, "PUT", s+"/a", hourly("tenant-7"), &o)
	if o.Effect != EffectRegistered || o.Revision != 1 {
		t.Fatalf("create = %+v", o)
	}
	c.must(200, "PUT", s+"/a", hourly("tenant-7"), &o)
	c.must(201, "PUT", s+"/b", hourly("tenant-7"), nil)

	var sch Schedule
	c.must(200, "GET", s+"/a", nil, &sch)
	if sch.ID != "a" || sch.Queue != "billing" || sch.Group != "tenant-7" || sch.Status != "active" || sch.Rule.Expression != "PT1H" || sch.NextRunAt == nil {
		t.Fatalf("schedule = %+v", sch)
	}
	c.must(404, "GET", "/hydra/v1/queues/other/schedules/a", nil, nil)
	c.must(409, "PUT", "/hydra/v1/queues/other/schedules/a", hourly(""), nil)

	c.must(200, "POST", s+"/a/pause", nil, &o)
	if o.Effect != EffectPaused {
		t.Fatalf("pause = %+v", o)
	}
	c.must(200, "POST", s+"/a/pause", nil, &o)
	if o.Effect != EffectUnchanged {
		t.Fatalf("pause again = %+v", o)
	}
	c.must(200, "POST", s+"/a/resume", nil, nil)
	c.must(404, "POST", s+"/a/explode", nil, nil)
	c.must(404, "POST", s+"/missing/pause", nil, nil)

	var page Page[Schedule]
	c.must(200, "GET", s+"?limit=1", nil, &page)
	if len(page.Items) != 1 || page.Next == "" {
		t.Fatalf("first page = %+v", page)
	}
	var page2 Page[Schedule]
	c.must(200, "GET", s+"?limit=1&after="+page.Next, nil, &page2)
	if len(page2.Items) != 1 || page2.Next != "" || page2.Items[0].ID == page.Items[0].ID {
		t.Fatalf("second page = %+v", page2)
	}

	// Data: put, patch, rollback.
	c.must(200, "PUT", s+"/a/data", `{"n":2,"k":"v"}`, &o)
	if o.Effect != EffectDataChanged || o.Revision < 2 {
		t.Fatalf("put data = %+v", o)
	}
	c.must(200, "PATCH", s+"/a/data", `{"k":null}`, nil, "Content-Type", "application/merge-patch+json")
	c.must(400, "PATCH", s+"/a/data", `{"k":null}`, nil, "Content-Type", "text/plain")
	c.must(200, "POST", s+"/a/rollback", map[string]int{"revision": 1}, nil)

	// Groups are global in an embedded queue.
	var stats GroupStats
	c.must(200, "GET", "/hydra/v1/groups/tenant-7", nil, &stats)
	if stats.Schedules["active"] != 2 {
		t.Fatalf("group stats = %+v", stats)
	}
	c.must(200, "POST", "/hydra/v1/groups/tenant-7/pause", nil, &o)
	if o.Effect != EffectGroupChanged || o.Changed == nil || *o.Changed != 2 {
		t.Fatalf("group pause = %+v", o)
	}
	var members Page[string]
	c.must(200, "GET", "/hydra/v1/groups/tenant-7/members?status=paused", nil, &members)
	if fmt.Sprint(members.Items) != "[a b]" {
		t.Fatalf("members = %+v", members)
	}
	c.must(400, "GET", "/hydra/v1/groups/tenant-7/members?status=asleep", nil, nil)

	// Jobs.
	var job Job
	c.must(201, "POST", "/hydra/v1/queues/imports/jobs", map[string]any{"data": map[string]int{"row": 1}, "group": "batch-1", "run_at": time.Now().Add(time.Hour)}, &job)
	if job.ID == "" || job.Queue != "imports" || job.Status != "pending" {
		t.Fatalf("job = %+v", job)
	}
	var jobs struct{ Items []Job }
	c.must(200, "GET", "/hydra/v1/queues/imports/jobs?group=batch-1", nil, &jobs)
	if len(jobs.Items) != 1 || jobs.Items[0].ID != job.ID {
		t.Fatalf("jobs of batch-1 = %+v", jobs)
	}
	c.must(400, "GET", "/hydra/v1/queues/imports/jobs", nil, nil)
	c.must(404, "DELETE", "/hydra/v1/queues/other/jobs/"+job.ID, nil, nil)
	c.must(204, "DELETE", "/hydra/v1/queues/imports/jobs/"+job.ID, nil, nil)
	c.must(404, "DELETE", "/hydra/v1/queues/imports/jobs/"+job.ID, nil, nil)

	var dl struct{ Items []DeadLetter }
	c.must(200, "GET", "/hydra/v1/queues/imports/dead-letters", nil, &dl)
	c.must(404, "POST", "/hydra/v1/queues/imports/dead-letters/nope/requeue", nil, nil)

	// Delete, then gone.
	c.must(200, "DELETE", s+"/b", nil, &o)
	if o.Effect != EffectDeleted {
		t.Fatalf("delete = %+v", o)
	}
	c.must(404, "GET", s+"/b", nil, nil)

	if n := g.Metrics().Requests("GET /v1/queues/{queue}/schedules/{id}", 200); n < 1 {
		t.Fatalf("metrics counted %d GETs", n)
	}
	var buf bytes.Buffer
	g.Metrics().WriteMetrics(&buf)
	if !strings.Contains(buf.String(), `hydra_gateway_requests_total{route="PUT /v1/queues/{queue}/schedules/{id}",code="201"}`) {
		t.Fatalf("metrics:\n%s", buf.String())
	}
}

// Bad requests name the field at fault.
func TestInvalidRequests(t *testing.T) {
	g, _ := New(FromQueue(startQueue(t)), WithInsecure(), WithMaxBody(1024))
	c := serve(t, g)
	const s = "/v1/queues/billing/schedules"

	cases := []struct {
		path  string
		body  any
		field string
	}{
		{s + "/a", `{"rule":{"type":"weekly","expression":"x"}}`, "rule.type"},
		{s + "/a", `{"rule":{"type":"interval","expression":"1h"}}`, "rule.expression"},
		{s + "/a", `{"rule":{"type":"cron","expression":"0 9 * * *"},"target":"x"}`, "target"},
		{s + "/a", `{"rule":{"type":"cron","expression":"0 9 * * *"},"surprise":1}`, "body"},
		{s + "/a", `{"rule":{"type":"cron","expression":"0 9 * * *"},"misfire":"often"}`, "misfire"},
		{s + "/a", `{"rule":{"type":"cron","expression":"0 9 * * *"},"data":1,"data_base64":"AA=="}`, "data"},
		{s + "/a%23b", hourly(""), "id"},
		{"/v1/queues/bill*/schedules/a", hourly(""), "queue"},
		{s + "/a", strings.Repeat("x", 2048), "body"},
	}
	for _, tc := range cases {
		var e errorBody
		if got := c.do("PUT", tc.path, tc.body, &e); got != 400 || e.Field != tc.field {
			t.Fatalf("PUT %s %v = %d %+v, want 400 on %s", tc.path, tc.body, got, e, tc.field)
		}
	}
}

// Requests authenticate as NATS clients and are allowed by their
// publish permissions.
func TestAuthAndPermissions(t *testing.T) {
	user, _ := nkeys.CreateUser()
	pub, _ := user.PublicKey()
	auth, err := NewAuthenticator(AuthConfig{Users: []User{
		{User: "billing", Password: "s3cret", Permissions: &Permissions{Publish: &SubjectPermission{
			Allow: []string{"schedule.billing", "$HYDRA.INFO.billing"},
		}}},
		{Nkey: pub},
	}})
	if err != nil {
		t.Fatal(err)
	}
	g, _ := New(FromQueue(startQueue(t)), WithAuthenticator(auth))
	c := serve(t, g)

	c.must(401, "GET", "/v1/capabilities", nil, nil)

	c.auth = func(r *http.Request, _ []byte) { r.SetBasicAuth("billing", "wrong") }
	c.must(401, "GET", "/v1/capabilities", nil, nil)

	c.auth = func(r *http.Request, _ []byte) { r.SetBasicAuth("billing", "s3cret") }
	c.must(201, "PUT", "/v1/queues/billing/schedules/a", hourly(""), nil)
	c.must(200, "GET", "/v1/queues/billing/schedules/a", nil, nil)
	c.must(403, "PUT", "/v1/queues/payroll/schedules/a", hourly(""), nil)
	c.must(403, "POST", "/v1/queues/billing/jobs", map[string]any{}, nil)
	c.must(403, "POST", "/v1/groups/g/pause", nil, nil)

	// An NKey user signs the request; any change voids it.
	c.auth = func(r *http.Request, body []byte) {
		if err := SignRequest(r, body, user, "", time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	c.must(200, "POST", "/v1/queues/billing/schedules/a/pause", nil, nil)
	c.must(201, "POST", "/v1/queues/payroll/jobs", map[string]any{"data": 1}, nil)
	c.auth = func(r *http.Request, body []byte) {
		if err := SignRequest(r, body, user, "", time.Now()); err != nil {
			t.Fatal(err)
		}
		r.Body = io.NopCloser(strings.NewReader(`{"data":2}`))
		r.ContentLength = 10
	}
	c.must(401, "POST", "/v1/queues/payroll/jobs", map[string]any{"data": 1}, nil)
}

// bridgeHarness is hydra-scheduler without a broker.
type bridgeHarness struct {
	store *memory.Storage
	pub   *publisher
	gw    *Gateway
	c     *client
}

type publisher struct {
	mu   sync.Mutex
	msgs []bridge.Message
}

func (p *publisher) Publish(_ context.Context, msg bridge.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.msgs = append(p.msgs, msg)
	return nil
}

func newBridgeHarness(t *testing.T, cfg BridgeConfig) *bridgeHarness {
	t.Helper()
	h := &bridgeHarness{store: memory.New(), pub: &publisher{}}
	b := bridge.New(h.pub)
	svc, err := scheduling.New(scheduling.Config{Store: h.store, Deliver: b.Deliver})
	if err != nil {
		t.Fatal(err)
	}
	b.Register(svc)
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := svc.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})

	backend := FromBridge(b, h.store, cfg)
	t.Cleanup(backend.Close)
	if h.gw, err = New(backend, WithInsecure()); err != nil {
		t.Fatal(err)
	}
	h.c = serve(t, h.gw)
	return h
}

// The REST routes of hydra-scheduler go through the bridge as
// the definitions a producer would publish.
func TestBridgeBackend(t *testing.T) {
	h := newBridgeHarness(t, BridgeConfig{})
	c := h.c
	const s = "/v1/queues/reminders/schedules"

	var caps struct{ Capabilities []string }
	c.must(200, "GET", "/v1/capabilities", nil, &caps)
	if fmt.Sprint(caps.Capabilities) != "[schedules schedule_data groups events]" {
		t.Fatalf("capabilities = %v", caps.Capabilities)
	}

	var o Outcome
	spec := hourly("tenant-7")
	spec.Type, spec.Source = "com.acme.reminder", "/billing"
	c.must(201, "PUT", s+"/r-1", spec, &o)
	c.must(200, "PUT", s+"/r-1", spec, &o)
	if o.Effect != EffectUnchanged {
		t.Fatalf("same definition again = %+v", o)
	}
	c.must(201, "PUT", s+"/r-2", hourly("tenant-7"), nil)

	var sch Schedule
	c.must(200, "GET", s+"/r-1", nil, &sch)
	if sch.ID != "r-1" || sch.Group != "tenant-7" || sch.Target != "reminders" || sch.Revision != 1 || sch.Rule.Expression != "PT1H" {
		t.Fatalf("schedule = %+v", sch)
	}
	c.must(404, "GET", s+"/nope", nil, nil)
	c.must(404, "POST", s+"/nope/pause", nil, nil)
	c.must(400, "PUT", s+"/r-3", ScheduleSpec{Rule: RuleSpec{Type: "interval", Expression: "PT1H"}, Name: "x"}, nil)

	var e errorBody
	if got := c.do("PUT", s+"/r-3", ScheduleSpec{Rule: RuleSpec{Type: "cron", Expression: "not cron"}}, &e); got != 400 || e.Field != "recurrencerule" {
		t.Fatalf("bad cron = %d %+v", got, e)
	}

	c.must(200, "POST", s+"/r-1/pause", nil, &o)
	if o.Effect != EffectPaused {
		t.Fatalf("pause = %+v", o)
	}
	c.must(200, "PUT", s+"/r-1/data", `{"n":2}`, &o, "Content-Type", "application/json")
	if o.Effect != EffectDataChanged || o.Revision != 2 {
		t.Fatalf("put data = %+v", o)
	}
	c.must(400, "PUT", s+"/r-1/data?apply=instant", `{"n":3}`, nil)

	// Groups are per queue.
	c.must(200, "POST", "/v1/queues/reminders/groups/tenant-7/pause", nil, &o)
	if o.Effect != EffectGroupChanged || *o.Changed != 1 {
		t.Fatalf("group pause = %+v (r-1 was paused already)", o)
	}
	var stats GroupStats
	c.must(200, "GET", "/v1/queues/reminders/groups/tenant-7", nil, &stats)
	if stats.Schedules["paused"] != 2 {
		t.Fatalf("stats = %+v", stats)
	}
	var page Page[Schedule]
	c.must(200, "GET", s+"?group=tenant-7&limit=1", nil, &page)
	if len(page.Items) != 1 || page.Items[0].ID != "r-1" || page.Next != "r-1" {
		t.Fatalf("first page = %+v", page)
	}
	var page2 Page[Schedule]
	c.must(200, "GET", s+"?group=tenant-7&after=r-1", nil, &page2)
	if len(page2.Items) != 1 || page2.Items[0].ID != "r-2" || page2.Next != "" {
		t.Fatalf("second page = %+v", page2)
	}
	c.must(400, "GET", s, nil, nil)

	c.must(200, "DELETE", s+"/r-2", nil, &o)
	if o.Effect != EffectDeleted {
		t.Fatalf("delete = %+v", o)
	}
}

// Events are definitions as a producer publishes them: binary,
// structured or in a batch.
func TestBridgeEvents(t *testing.T) {
	h := newBridgeHarness(t, BridgeConfig{Subjects: []string{"schedule.reminders", "schedule.billing.>"}})
	c := h.c
	const ev = "/v1/queues/reminders/events"

	ce := func(id, extra string) []string {
		hs := []string{"ce-specversion", "1.0", "ce-id", "e-" + id, "ce-source", "/test", "ce-type", "t",
			"ce-recurrenceid", id, "ce-recurrencetype", "interval", "ce-recurrencerule", "PT1H", "Content-Type", "text/plain"}
		if extra != "" {
			k, v, _ := strings.Cut(extra, "=")
			hs = append(hs, k, v)
		}
		return hs
	}

	var o Outcome
	c.must(201, "POST", ev, "hello", &o, ce("b-1", "")...)
	c.must(409, "POST", ev, "other", &o, ce("b-1", "")...) // a create of a live schedule
	c.must(200, "POST", ev, "other", &o, ce("b-1", "ce-recurrenceaction=replace")...)
	if o.Effect != EffectRegistered || o.Revision != 2 {
		t.Fatalf("replace = %+v", o)
	}
	var e errorBody
	if got := c.do("POST", ev, "x", &e, ce("b-2", "ce-recurrencemisfire=often")...); got != 400 || e.Field != "recurrencemisfire" {
		t.Fatalf("bad misfire = %d %+v", got, e)
	}

	structured := map[string]any{
		"specversion": "1.0", "id": "s-1", "source": "/test", "type": "t",
		"recurrenceid": "s-1", "recurrencetype": "interval", "recurrencerule": "PT2H", "recurrencepriority": 3,
		"data": map[string]int{"n": 1},
	}
	c.must(201, "POST", ev, structured, &o, "Content-Type", "application/cloudevents+json")
	var sch Schedule
	c.must(200, "GET", "/v1/queues/reminders/schedules/s-1", nil, &sch)
	if sch.Priority != 3 || sch.Rule.Expression != "PT2H" {
		t.Fatalf("structured = %+v", sch)
	}

	batch := []map[string]any{
		{"specversion": "1.0", "id": "x-1", "source": "/test", "type": "t", "recurrenceid": "x-1", "recurrencetype": "interval", "recurrencerule": "PT1H"},
		{"specversion": "1.0", "id": "x-2", "source": "/test", "type": "t", "recurrenceid": "x-1", "recurrenceaction": "pause"},
		{"specversion": "1.0", "id": "x-3", "source": "/test", "type": "t", "recurrenceid": "x-2", "recurrencetype": "nope", "recurrencerule": "PT1H"},
	}
	var res struct {
		Results []struct {
			Effect string
			Status int
			Code   string
		}
	}
	c.must(200, "POST", ev, batch, &res, "Content-Type", "application/cloudevents-batch+json")
	if len(res.Results) != 3 || res.Results[0].Effect != "registered" || res.Results[1].Effect != "paused" || res.Results[2].Status != 400 {
		t.Fatalf("batch = %+v", res)
	}

	// Only the configured subjects.
	c.must(400, "POST", "/v1/queues/payroll/events", "x", nil, ce("p-1", "")...)
	c.must(201, "POST", "/v1/queues/billing.eu/events", "x", nil, ce("p-1", "")...)
	c.must(400, "PUT", "/v1/queues/payroll/schedules/p-1", hourly(""), nil)

	// No recurrence: not a definition.
	c.must(400, "POST", ev, "x", nil, "ce-specversion", "1.0", "ce-id", "n", "ce-source", "/t", "ce-type", "t")
}

// Concurrent writes of one schedule apply in the order received.
func TestBridgeConcurrentWrites(t *testing.T) {
	h := newBridgeHarness(t, BridgeConfig{Ingest: bridge.IngestConfig{Workers: 4, Batch: 16}})
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			id := fmt.Sprintf("c-%d", i)
			p := "/v1/queues/reminders/schedules/" + id
			if got := h.c.do("PUT", p, hourly("load"), nil); got != 201 {
				t.Errorf("create %s = %d", id, got)
			}
			if got := h.c.do("POST", p+"/pause", nil, nil); got != 200 {
				t.Errorf("pause %s = %d", id, got)
			}
		})
	}
	wg.Wait()
	var stats GroupStats
	h.c.must(200, "GET", "/v1/queues/reminders/groups/load", nil, &stats)
	if stats.Schedules["paused"] != 20 {
		t.Fatalf("stats = %+v", stats)
	}
}

// An id with an escaped slash or space is one path segment, with
// and without a base path.
func TestEscapedIDs(t *testing.T) {
	for _, base := range []string{"", "/hydra"} {
		g, _ := New(FromQueue(startQueue(t)), WithInsecure(), WithBasePath(base))
		srv := httptest.NewServer(g)
		defer srv.Close()
		body, _ := json.Marshal(hourly(""))
		req, _ := http.NewRequest("PUT", srv.URL+base+"/v1/queues/q/schedules/a%2Fb%20c", bytes.NewReader(body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if err := resp.Body.Close(); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != 201 {
			t.Fatalf("base %q: PUT = %d", base, resp.StatusCode)
		}
		resp, err = http.Get(srv.URL + base + "/v1/queues/q/schedules/a%2Fb%20c")
		if err != nil {
			t.Fatal(err)
		}
		var s Schedule
		if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
			t.Fatalf("base %q: %v", base, err)
		}
		if err := resp.Body.Close(); err != nil {
			t.Fatal(err)
		}
		if s.ID != "a/b c" {
			t.Fatalf("base %q: got id %q", base, s.ID)
		}
	}
}
