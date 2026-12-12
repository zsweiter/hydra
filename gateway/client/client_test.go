package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
	"github.com/zsweiter/hydra"
	"github.com/zsweiter/hydra/bridge"
	hydra_client "github.com/zsweiter/hydra/gateway/client"
	httpgateway "github.com/zsweiter/hydra/gateway/http"
	"github.com/zsweiter/hydra/scheduling"
	"github.com/zsweiter/hydra/storage/memory"
)

var ctx = context.Background()

func startQueue(t *testing.T) hydra.Queue {
	t.Helper()
	q := hydra.New(hydra.Config{Storage: memory.New(), MinWorkers: 1, MaxWorkers: 2, BatchSize: 10, LeaseTTL: time.Minute, MaxRetries: 1})
	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := q.Stop(ctx); err != nil {
			t.Error(err)
		}
	})
	return q
}

func serve(t *testing.T, backend any, base string, auth httpgateway.AuthConfig) string {
	t.Helper()
	a, err := httpgateway.NewAuthenticator(auth)
	if err != nil {
		t.Fatal(err)
	}
	gw, err := httpgateway.New(backend, httpgateway.WithAuthenticator(a), httpgateway.WithBasePath(base))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gw)
	t.Cleanup(srv.Close)
	return srv.URL + base
}

// must returns v, failing the test (by a panic, which fails it
// with the stack) on an error.
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func newUser(t *testing.T) (nkeys.KeyPair, []byte, string) {
	t.Helper()
	kp := must(nkeys.CreateUser())
	seed := must(kp.Seed())
	return kp, seed, must(kp.PublicKey())
}

func allow(subjects ...string) *httpgateway.Permissions {
	return &httpgateway.Permissions{Publish: &httpgateway.SubjectPermission{Allow: subjects}}
}

// Every call of an embedded queue's gateway, signed with an NKey
// or with a password, under a base path.
func TestQueueScheduler(t *testing.T) {
	_, seed, pub := newUser(t)
	url := serve(t, httpgateway.FromQueue(startQueue(t)), "/hydra", httpgateway.AuthConfig{Users: []httpgateway.User{
		{Nkey: pub, Permissions: allow(">")},
		{User: "billing", Password: "pw", Permissions: allow("schedule.billing", "$HYDRA.INFO.billing")},
	}})
	s := must(hydra_client.Connect(ctx, hydra_client.WithGateway(url), hydra_client.WithNKey(seed)))

	caps := must(s.Capabilities(ctx))
	if !slices.Contains(caps, "schedules") || slices.Contains(caps, "events") {
		t.Fatalf("capabilities %v", caps)
	}
	spec := must(s.OpenAPI(ctx))
	if !json.Valid(spec) || !strings.Contains(string(spec), `"/hydra"`) {
		t.Fatalf("openapi: %.200s", spec)
	}

	// An id that needs escaping, signed as sent.
	const q, id = "emails", "digest 1/a"
	hourly := hydra_client.JobSchedule{
		ID: id, Rule: hydra_client.IntervalRule(time.Hour).WithOffset(-5 * time.Minute),
		Data: []byte(`{"to":"team","n":1}`), Group: "tenant-7", MisfirePolicy: hydra_client.MisfireRunOnce,
	}
	if r := must(s.UpsertSchedule(ctx, q, hourly)); r.Effect != hydra_client.EffectRegistered || r.Revision != 1 {
		t.Fatalf("upsert: %+v", r)
	}
	// An embedded queue replaces it again, in a new revision.
	if r := must(s.UpsertSchedule(ctx, q, hourly)); r.Effect != hydra_client.EffectRegistered || r.Revision != 2 {
		t.Fatalf("upsert again: %+v", r)
	}
	got := must(s.GetSchedule(ctx, q, id))
	if got.ID != id || got.Group != "tenant-7" || got.Rule.Type != hydra_client.ScheduleTypeInterval ||
		got.Rule.Interval != time.Hour || got.Rule.Offset != -5*time.Minute || got.Misfire != "run_once" {
		t.Fatalf("get: %+v", got)
	}

	for _, step := range []struct {
		do   func(context.Context, hydra_client.QueueName, string) (hydra_client.Result, error)
		want string
	}{{s.PauseSchedule, "paused"}, {s.PauseSchedule, "unchanged"}, {s.ResumeSchedule, "resumed"}} {
		if r := must(step.do(ctx, q, id)); r.Effect != step.want {
			t.Fatalf("got %s, want %s", r.Effect, step.want)
		}
	}

	for _, change := range []hydra_client.DataChange{
		{Op: hydra_client.DataPatch, Data: []byte(`{"n":2}`)},
		{Op: hydra_client.DataPut, Data: []byte("hi"), ContentType: "text/plain", ApplyInstant: true},
		{Op: hydra_client.DataRollback},
	} {
		if r := must(s.ChangeScheduleData(ctx, q, id, change)); r.Effect != hydra_client.EffectDataChanged {
			t.Fatalf("data %d: %+v", change.Op, r)
		}
	}

	// Pages, by hand and iterated.
	for i := range 4 {
		other := hourly
		other.ID = "s" + string(rune('a'+i))
		must(s.UpsertSchedule(ctx, q, other))
	}
	page := must(s.ListSchedules(ctx, q, hydra_client.ScheduleQuery{Limit: 2}))
	if len(page.Items) != 2 || page.Next == "" {
		t.Fatalf("page: %d items, next %q", len(page.Items), page.Next)
	}
	var ids []string
	for sch, err := range s.AllSchedules(ctx, q, hydra_client.ScheduleQuery{Limit: 2}) {
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, sch.ID)
	}
	if len(ids) != 5 {
		t.Fatalf("iterated %v", ids)
	}

	// An embedded queue's groups are global: no queue.
	if st := must(s.GroupStats(ctx, "", "tenant-7")); st.Schedules["active"] != 5 {
		t.Fatalf("stats: %+v", st)
	}
	var members []string
	for m, err := range s.AllGroupMembers(ctx, "", "tenant-7", hydra_client.MemberQuery{Limit: 3}) {
		if err != nil {
			t.Fatal(err)
		}
		members = append(members, m)
	}
	if len(members) != 5 {
		t.Fatalf("members %v", members)
	}
	if r := must(s.PauseGroup(ctx, "", "tenant-7")); r.Effect != hydra_client.EffectGroupChanged || r.Changed != 5 {
		t.Fatalf("group pause: %+v", r)
	}

	// Errors.
	if r := must(s.CancelSchedule(ctx, q, id)); r.Effect != hydra_client.EffectCancelled {
		t.Fatalf("cancel: %+v", r)
	}
	if r := must(s.RemoveSchedule(ctx, q, id)); r.Effect != hydra_client.EffectDeleted {
		t.Fatalf("delete: %+v", r)
	}
	if _, err := s.GetSchedule(ctx, q, id); !errors.Is(err, hydra_client.ErrNotFound) {
		t.Fatalf("get deleted: %v", err)
	}
	_, err := s.UpsertSchedule(ctx, q, hydra_client.JobSchedule{ID: "bad", Rule: hydra_client.CronRule("not cron")})
	var e *hydra_client.Error
	if !errors.As(err, &e) || !errors.Is(err, hydra_client.ErrInvalid) || e.Status != 400 || e.Field == "" {
		t.Fatalf("invalid rule: %#v", err)
	}

	billing := must(hydra_client.Connect(ctx, hydra_client.WithGateway(url), hydra_client.WithBasicAuth("billing", "pw")))
	must(billing.UpsertSchedule(ctx, "billing", hourly))
	if _, err := billing.UpsertSchedule(ctx, "emails", hourly); !errors.Is(err, hydra_client.ErrForbidden) {
		t.Fatalf("another queue: %v", err)
	}
	wrong := must(hydra_client.Connect(ctx, hydra_client.WithGateway(url), hydra_client.WithBasicAuth("billing", "nope")))
	if _, err := wrong.Capabilities(ctx); !errors.Is(err, hydra_client.ErrUnauthorized) {
		t.Fatalf("wrong password: %v", err)
	}
}

// hydra-scheduler's gateway, as a decentralized JWT user from a
// .creds file: REST and CloudEvents, binary and batch.
func TestHydraScheduler(t *testing.T) {
	store := memory.New()
	b := bridge.New(nopPublisher{})
	svc := must(scheduling.New(scheduling.Config{Store: store, Deliver: b.Deliver}))
	b.Register(svc)
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := svc.Stop(ctx); err != nil {
			t.Error(err)
		}
	})
	backend := httpgateway.FromBridge(b, store, httpgateway.BridgeConfig{})
	t.Cleanup(backend.Close)

	// Operator, account and user, as nsc makes them.
	op := must(nkeys.CreateOperator())
	opPub := must(op.PublicKey())
	acc := must(nkeys.CreateAccount())
	accPub := must(acc.PublicKey())
	opJWT := must(jwt.NewOperatorClaims(opPub).Encode(op))
	accJWT := must(jwt.NewAccountClaims(accPub).Encode(op))
	user, seed, userPub := newUser(t)
	_ = user
	uc := jwt.NewUserClaims(userPub)
	uc.Pub.Allow.Add("schedule.reminders", "$HYDRA.INFO.reminders")
	creds := must(jwt.FormatUserConfig(must(uc.Encode(acc)), seed))

	url := serve(t, backend, "", httpgateway.AuthConfig{Operator: []string{opJWT}, ResolverPreload: map[string]string{accPub: accJWT}})
	s := must(hydra_client.Connect(ctx, hydra_client.WithGateway(url), hydra_client.WithCreds(creds)))
	const q = "reminders"

	r1 := hydra_client.JobSchedule{ID: "r1", Rule: hydra_client.CronRule("0 9 * * *").WithTimezone("America/Santiago"), Group: "t7", Jitter: time.Minute}
	if r := must(s.UpsertSchedule(ctx, q, r1)); r.Effect != hydra_client.EffectRegistered {
		t.Fatalf("upsert: %+v", r)
	}
	if r := must(s.UpsertSchedule(ctx, q, r1)); r.Effect != hydra_client.EffectUnchanged {
		t.Fatalf("upsert again: %+v", r)
	}

	// Binary mode, with a value that needs percent-encoding.
	def := hydra_client.Definition{ID: "e1", Source: "/billing", Type: "com.acme.reminder", DataContentType: "application/json", Data: []byte(`{"n":1}`),
		Extensions: map[string]string{"recurrenceid": "r2", "recurrencetype": "interval", "recurrencerule": "PT1H", "recurrencegroup": "t7", "note": "año 100%"}}
	if r := must(s.SendDefinition(ctx, q, def)); r.Effect != hydra_client.EffectRegistered {
		t.Fatalf("definition: %+v", r)
	}

	bad := def
	bad.ID, bad.Extensions = "e2", map[string]string{"recurrenceid": "r3", "recurrencetype": "cron", "recurrencerule": "nope"}
	raw := def
	raw.ID, raw.DataContentType, raw.Data = "e3", "application/octet-stream", []byte{0, 1, 2}
	raw.Extensions = map[string]string{"recurrenceid": "r4", "recurrencetype": "interval", "recurrencerule": "PT1H"}
	results := must(s.SendDefinitions(ctx, q, []hydra_client.Definition{def, bad, raw}))
	if results[0].Err != nil || results[0].Effect != hydra_client.EffectUnchanged {
		t.Fatalf("batch 0: %+v", results[0])
	}
	if !errors.Is(results[1].Err, hydra_client.ErrInvalid) {
		t.Fatalf("batch 1: %+v", results[1])
	}
	if results[2].Err != nil || results[2].Effect != hydra_client.EffectRegistered {
		t.Fatalf("batch 2: %+v", results[2])
	}

	members := must(s.GroupMembers(ctx, q, "t7", hydra_client.MemberQuery{}))
	if slices.Sort(members.Items); !slices.Equal(members.Items, []string{"r1", "r2"}) {
		t.Fatalf("members %v", members.Items)
	}
	if r := must(s.PauseGroup(ctx, q, "t7")); r.Changed != 2 {
		t.Fatalf("group pause: %+v", r)
	}
	if _, err := s.UpsertSchedule(ctx, "billing", r1); !errors.Is(err, hydra_client.ErrForbidden) {
		t.Fatalf("another queue: %v", err)
	}
}

type nopPublisher struct{}

func (nopPublisher) Publish(context.Context, bridge.Message) error { return nil }
