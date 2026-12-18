package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/domain"
	httpgateway "github.com/zsweiter/hydra/gateway/http"
	"github.com/zsweiter/hydra/scheduling"
	"github.com/zsweiter/hydra/storage/memory"
)

type nopPublisher struct{}

func (nopPublisher) Publish(context.Context, bridge.Message) error { return nil }

// harness is a hydra-scheduler: a bridge on a memory store, its
// gateway, and a NATS client whose publish hands the message to
// the bridge as the broker would.
type harness struct {
	store *memory.Storage
	http  *Scheduler
	nats  *Scheduler
	last  bridge.Result // of the last message published over NATS
}

func newHarness(t testing.TB) *harness {
	t.Helper()
	h := &harness{store: memory.New()}
	b := bridge.New(nopPublisher{})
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

	backend := httpgateway.FromBridge(b, h.store, httpgateway.BridgeConfig{Source: "hydra.producer"})
	t.Cleanup(backend.Close)
	gw, err := httpgateway.New(backend, httpgateway.WithInsecure())
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(gw)
	t.Cleanup(srv.Close)

	if h.http, err = Connect(context.Background(), WithGateway(srv.URL)); err != nil {
		t.Fatal(err)
	}

	h.nats = &Scheduler{transport: TransportNATS, prefix: "schedule.", source: "hydra.producer"}
	h.nats.publish = func(ctx context.Context, m *nats.Msg) error {
		h.last = b.Handle(ctx, []bridge.Message{{Subject: m.Subject, Header: bridge.Header(m.Header), Data: m.Data, ID: m.Header.Get(jetstream.MsgIDHeader)}})[0]
		return nil
	}
	return h
}

func (h *harness) load(t testing.TB, queue, id string) *domain.JobSchedule {
	t.Helper()
	s, err := h.store.LoadSchedule(context.Background(), queue+"|"+id)
	if err != nil {
		t.Fatalf("load %s: %v", id, err)
	}
	return s
}

// The same call over NATS and over HTTP stores the same schedule.
func TestTransportParity(t *testing.T) {
	h := newHarness(t)
	const q = "reminders"
	start := time.Date(2031, 1, 2, 3, 4, 5, 0, time.UTC)
	end := start.AddDate(1, 0, 0)

	for name, js := range map[string]JobSchedule{
		"cron": {Rule: CronRule("0 9 * * 1-5").WithTimezone("America/Santiago").WithStartAt(start).WithEndAt(end).WithOffset(-10 * time.Minute),
			Data: []byte(`{"n":1}`), Group: "t7", MisfirePolicy: MisfireCatchUp, Priority: 3, MaxJobs: 9, Jitter: time.Minute,
			Type: "com.acme.reminder", Source: "/billing", Target: "reminders.out"},
		"rrule":    {Rule: RRuleRule("FREQ=WEEKLY;BYDAY=MO"), Data: []byte{0, 1, 2}, ContentType: "application/octet-stream"},
		"interval": {Rule: IntervalRule(90 * time.Minute), Data: []byte("plain"), ContentType: "text/plain"},
		"once":     {Rule: OnceRule(start), MisfirePolicy: MisfireRunOnce},
	} {
		hs, ns := js, js
		hs.ID, ns.ID = "h-"+name, "n-"+name
		if r, err := h.http.UpsertSchedule(t.Context(), q, hs); err != nil || r.Effect != EffectRegistered {
			t.Fatalf("%s over http: %+v %v", name, r, err)
		}
		if r, err := h.nats.UpsertSchedule(t.Context(), q, ns); err != nil || r.Effect != EffectAccepted {
			t.Fatalf("%s over nats: %+v %v", name, r, err)
		}
		if h.last.Outcome != bridge.Ack || h.last.Effect != bridge.EffectRegistered {
			t.Fatalf("%s over nats, the scheduler: %+v", name, h.last)
		}

		// A repeat is recognised over NATS as over HTTP.
		if _, err := h.nats.UpsertSchedule(t.Context(), q, ns); err != nil || h.last.Effect != bridge.EffectUnchanged {
			t.Fatalf("%s again over nats: %v %+v", name, err, h.last)
		}

		a, b := h.load(t, q, hs.ID), h.load(t, q, ns.ID)
		// The headers occurrences carry: the same, but the stream's
		// deduplication id ("11:Nats-Msg-Id...", sorted first).
		ah, bh := a.Metadata["bridge.headers"], b.Metadata["bridge.headers"]
		if _, rest, _ := strings.Cut(ah, ";"); !strings.Contains(bh, ";11:Nats-Msg-Id") || !strings.HasSuffix(bh, rest) {
			t.Errorf("%s headers:\nnats %s\nhttp %s", name, bh, ah)
		}
		for _, s := range []*domain.JobSchedule{a, b} {
			s.ID, s.CreatedAt, s.UpdatedAt, s.Version = "", time.Time{}, time.Time{}, 0
			s.NextRunAt, s.LastRunAt = nil, nil
			if name == "interval" {
				s.Rule.StartAt = nil // anchored on its creation
			}
			s.Rule.Offset = 0 // the offset plus a random jitter, below
			// Its id (whose fingerprint differs), its event's trace
			// and the random jitter.
			for _, k := range []string{"bridge.id", "bridge.fingerprint", "bridge.jitter", "bridge.headers", "bridge.trace_id"} {
				delete(s.Metadata, k)
			}
		}
		if got, want := mustJSON(b), mustJSON(a); got != want {
			t.Errorf("%s:\nnats %s\nhttp %s", name, got, want)
		}
	}

	// Changes: they apply over NATS as over HTTP.
	for _, step := range []struct {
		name string
		call func(s *Scheduler, id string) (Result, error)
	}{
		{"pause", func(s *Scheduler, id string) (Result, error) { return s.PauseSchedule(t.Context(), q, id) }},
		{"resume", func(s *Scheduler, id string) (Result, error) { return s.ResumeSchedule(t.Context(), q, id) }},
		{"put", func(s *Scheduler, id string) (Result, error) {
			return s.ChangeScheduleData(t.Context(), q, id, DataChange{Op: DataPut, Data: []byte(`{"n":2,"k":1}`), ContentType: "application/json"})
		}},
		{"patch", func(s *Scheduler, id string) (Result, error) {
			return s.ChangeScheduleData(t.Context(), q, id, DataChange{Op: DataPatch, Data: []byte(`{"k":null}`)})
		}},
		{"rollback", func(s *Scheduler, id string) (Result, error) {
			return s.ChangeScheduleData(t.Context(), q, id, DataChange{Op: DataRollback, Revision: 2})
		}},
		{"cancel", func(s *Scheduler, id string) (Result, error) { return s.CancelSchedule(t.Context(), q, id) }},
	} {
		if _, err := step.call(h.http, "h-cron"); err != nil {
			t.Fatalf("%s over http: %v", step.name, err)
		}
		if _, err := step.call(h.nats, "n-cron"); err != nil || h.last.Outcome != bridge.Ack {
			t.Fatalf("%s over nats: %v %+v", step.name, err, h.last)
		}
		a, b := h.load(t, q, "h-cron"), h.load(t, q, "n-cron")
		if a.Status != b.Status || string(a.Data) != string(b.Data) || a.Metadata["content-type"] != b.Metadata["content-type"] {
			t.Fatalf("after %s: http %s %s, nats %s %s", step.name, a.Status, a.Data, b.Status, b.Data)
		}
	}

	// Groups and removal.
	if _, err := h.nats.PauseGroup(t.Context(), q, "t7"); err != nil || h.last.Effect != bridge.EffectGroupChanged {
		t.Fatalf("group over nats: %v %+v", err, h.last)
	}
	if _, err := h.nats.RemoveSchedule(t.Context(), q, "n-once"); err != nil || h.last.Effect != bridge.EffectDeleted {
		t.Fatalf("remove over nats: %v %+v", err, h.last)
	}

	// A definition sent as it is.
	def := Definition{ID: "e1", Source: "/billing", Type: "com.acme.reminder", DataContentType: "application/json", Data: []byte(`{"n":1}`),
		Extensions: map[string]string{"recurrenceid": "n-def", "recurrencetype": "interval", "recurrencerule": "PT1H", "note": "año 100%"}}
	if r, err := h.nats.SendDefinition(t.Context(), q, def); err != nil || r.Effect != EffectAccepted || h.last.Effect != bridge.EffectRegistered {
		t.Fatalf("definition over nats: %+v %v %+v", r, err, h.last)
	}
	if s := h.load(t, q, "n-def"); !strings.Contains(s.Metadata["bridge.headers"], "7:ce-note1;9:año 100%") {
		t.Fatalf("the extension: %v", s.Metadata["bridge.headers"])
	}
}

// Over NATS, the client refuses what the scheduler would, and
// reads are unsupported.
func TestNATSRefusals(t *testing.T) {
	var published int
	s := &Scheduler{transport: TransportNATS, prefix: "schedule.", source: "x", publish: func(context.Context, *nats.Msg) error { published++; return nil }}
	c := t.Context()

	for name, err := range map[string]error{
		"get":     second(s.GetSchedule(c, "q", "a")),
		"list":    second(s.ListSchedules(c, "q", ScheduleQuery{})),
		"stats":   second(s.GroupStats(c, "q", "g")),
		"members": second(s.GroupMembers(c, "q", "g", MemberQuery{})),
		"caps":    second(s.Capabilities(c)),
		"openapi": second(s.OpenAPI(c)),
	} {
		if !errors.Is(err, ErrUnsupported) || !strings.HasPrefix(err.Error(), "hydra: unsupported: ") {
			t.Errorf("%s: %v", name, err)
		}
	}

	for name, tc := range map[string]struct {
		err   error
		field string
	}{
		"name":        {second(s.UpsertSchedule(c, "q", JobSchedule{ID: "a", Rule: CronRule("* * * * *"), Name: "n"})), "name"},
		"hash":        {second(s.UpsertSchedule(c, "q", JobSchedule{ID: "a#1", Rule: CronRule("* * * * *")})), contract.AttrRecID},
		"queue":       {second(s.PauseSchedule(c, "a b", "x")), "queue"},
		"globalgroup": {second(s.PauseGroup(c, "", "g")), "queue"},
		"instant":     {second(s.ChangeScheduleData(c, "q", "a", DataChange{Op: DataPut, ApplyInstant: true})), "apply"},
		"patch":       {second(s.ChangeScheduleData(c, "q", "a", DataChange{Op: DataPatch, Data: []byte("x")})), "data"},
		"plain event": {second(s.SendDefinition(c, "q", Definition{ID: "e", Source: "s", Type: "t"})), "recurrence"},
		"bad event":   {second(s.SendDefinition(c, "q", Definition{ID: "e", Source: "s", Type: "t", Extensions: map[string]string{"recurrenceid": "a", "recurrencetype": "nope"}})), contract.AttrRecType},
	} {
		var e *Error
		if !errors.As(tc.err, &e) || !errors.Is(tc.err, ErrInvalid) || e.Field != tc.field {
			t.Errorf("%s: %v (field %q, want %q)", name, tc.err, fieldOf(tc.err), tc.field)
		}
	}
	if published != 0 {
		t.Fatalf("%d refused changes published", published)
	}

	// What publishing fails with.
	for err, want := range map[error]error{
		jetstream.ErrNoStreamResponse: ErrInvalid,
		nats.ErrConnectionClosed:      ErrUnavailable,
		context.DeadlineExceeded:      context.DeadlineExceeded,
	} {
		s.publish = func(context.Context, *nats.Msg) error { return err }
		if _, got := s.PauseSchedule(c, "q", "a"); !errors.Is(got, want) {
			t.Errorf("publish failing with %v: %v, want %v", err, got, want)
		}
	}
}

func second[T any](_ T, err error) error { return err }

func fieldOf(err error) string {
	if e, ok := errors.AsType[*Error](err); ok {
		return e.Field
	}
	return ""
}

// TransportAuto takes the gateway when it answers pong, waiting
// for one starting, and the broker when none does.
func TestBootstrap(t *testing.T) {
	pong := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hydra/v1/ping" {
			_, _ = w.Write([]byte("pong"))
			return
		}
		http.NotFound(w, r)
	}))
	defer pong.Close()
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer other.Close()
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()

	var calls atomic.Int32
	starting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 3 {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("pong"))
	}))
	defer starting.Close()

	const noNATS = "nats://127.0.0.1:1" // nothing listens: connecting fails
	c := t.Context()

	s, err := Connect(c, WithGateway(pong.URL+"/hydra"), WithNATS(noNATS))
	if err != nil || s.Transport() != TransportHTTP || s.nc != nil {
		t.Fatalf("gateway answers: %v, %v", s, err)
	}
	if s, err = Connect(c, WithGateway(starting.URL), WithNATS(noNATS), WithPingWait(5*time.Second)); err != nil || s.Transport() != TransportHTTP {
		t.Fatalf("gateway starting: %v", err)
	}

	// No gateway: the broker, whose connection fails here.
	for _, url := range []string{other.URL, down.URL, pong.URL} {
		_, err := Connect(c, WithGateway(url), WithNATS(noNATS), WithPingWait(0))
		if err == nil || !strings.Contains(err.Error(), "connect to nats") {
			t.Errorf("no gateway at %s: %v", url, err)
		}
	}
	began := time.Now()
	if _, err := Connect(c, WithGateway(down.URL), WithPingWait(600*time.Millisecond)); err == nil || !strings.Contains(err.Error(), "does not answer") {
		t.Errorf("gateway only, down: %v", err)
	} else if waited := time.Since(began); waited < 400*time.Millisecond || waited > 3*time.Second {
		t.Errorf("pinged for %s, want about 600ms", waited)
	}

	// Explicit transports do not ping.
	if s, err := Connect(c, WithGateway(down.URL), WithTransport(TransportHTTP)); err != nil || s.Transport() != TransportHTTP {
		t.Errorf("TransportHTTP: %v", err)
	}
	for name, opts := range map[string][]Option{
		"nothing":            nil,
		"http without url":   {WithNATS(noNATS), WithTransport(TransportHTTP)},
		"nats without url":   {WithGateway(pong.URL), WithTransport(TransportNATS)},
		"unknown transport":  {WithGateway(pong.URL), WithTransport(9)},
		"nats unreachable":   {WithNATS(noNATS)},
		"negative ping wait": {WithGateway(pong.URL), WithPingWait(-1)},
	} {
		if _, err := Connect(c, opts...); err == nil {
			t.Errorf("%s: connected", name)
		}
	}
}

// Against a NATS server with JetStream, when HYDRA_TEST_NATS has
// its URL: TransportAuto chooses it without a gateway, and the
// stream stores the definitions.
func TestNATSServer(t *testing.T) {
	url := os.Getenv("HYDRA_TEST_NATS")
	if url == "" {
		t.Skip("HYDRA_TEST_NATS is not set")
	}
	c := t.Context()
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)
	stream, err := js.CreateOrUpdateStream(c, jetstream.StreamConfig{Name: "HYDRA_CLIENT_TEST", Subjects: []string{"schedule.clienttest.>"}, Storage: jetstream.MemoryStorage})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := js.DeleteStream(context.Background(), "HYDRA_CLIENT_TEST"); err != nil {
			t.Error(err)
		}
	}()

	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	s, err := Connect(c, WithGateway(down.URL), WithNATS(url), WithPingWait(0))
	if err != nil || s.Transport() != TransportNATS {
		t.Fatalf("connect: %v %v", s, err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()

	js1 := JobSchedule{ID: "a", Rule: CronRule("0 9 * * *"), Data: []byte(`{"n":1}`), Group: "g"}
	if r, err := s.UpsertSchedule(c, "clienttest.q", js1); err != nil || r.Effect != EffectAccepted {
		t.Fatalf("upsert: %+v %v", r, err)
	}
	if _, err := s.UpsertSchedule(c, "elsewhere", js1); !errors.Is(err, ErrInvalid) || fieldOf(err) != "queue" {
		t.Fatalf("no stream: %v", err)
	}

	m, err := stream.GetLastMsgForSubject(c, "schedule.clienttest.q")
	if err != nil {
		t.Fatal(err)
	}
	attrs := map[string]string{}
	for k := range m.Header {
		if name, ok := contract.NATS.Attribute(k); ok {
			attrs[name] = m.Header.Get(k)
		}
	}
	d, err := contract.ParseDefinition(attrs)
	if err != nil || d.ID != "a" || d.Group != "g" || d.Rule != "0 9 * * *" || attrs["type"] != "clienttest.q" || string(m.Data) != `{"n":1}` {
		t.Fatalf("stored %v %s: %+v %v", attrs, m.Data, d, err)
	}

	// With a connection of yours, Close leaves it open.
	s2, err := Connect(c, WithNATSConn(nc))
	if err != nil || s2.Transport() != TransportNATS {
		t.Fatal(err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	if !nc.IsConnected() {
		t.Fatal("Close closed the connection given")
	}
}
