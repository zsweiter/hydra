package hydra

import (
	"context"
	"strings"
	"testing"
	"time"
)

// recorder captures everything the client publishes, so tests
// inspect the wire result of every call.
type recorder struct {
	published []wire
}

type wire struct {
	subject, id, contentType string
	headers                  map[string]string
	data                     []byte
}

func (r *recorder) publish(_ context.Context, subject, id, contentType string, headers map[string]string, data []byte) error {
	r.published = append(r.published, wire{subject, id, contentType, headers, data})
	return nil
}

// newTestClient returns a client publishing into r.
func newTestClient(r *recorder) *Client {
	c := newClient(Config{Source: "hydra.producer", ContentType: "application/x-protobuf"})
	c.publish = r.publish
	return c
}

// attrs flattens the wire headers into the attribute map the
// scheduler reads.
func attrs(w wire) map[string]string {
	out := map[string]string{}
	for k, v := range w.headers {
		if name, ok := strings.CutPrefix(strings.ToLower(k), "ce-"); ok {
			out[name] = v
		}
	}
	return out
}

func (r *recorder) last() wire { return r.published[len(r.published)-1] }

// UpsertSchedule sends a replace definition on prefix+queue,
// carrying the whole rule; it is idempotent by id.
func TestUpsertSchedule(t *testing.T) {
	r := &recorder{}
	c := newTestClient(r)

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	err := c.UpsertSchedule(context.Background(), "payments.charges", JobSchedule{
		ID:   "renewal-sub-9",
		Rule: CronRule("0 9 * * *").WithTimezone("America/Santiago").WithOffset(-5 * time.Minute).WithStartAt(start),
		Data: []byte{0x08, 0x01},
	})
	if err != nil {
		t.Fatal(err)
	}
	w := r.last()
	if w.subject != "schedule.payments.charges" || w.contentType != "application/x-protobuf" {
		t.Fatalf("subject %q content type %q", w.subject, w.contentType)
	}
	got := attrs(w)
	want := map[string]string{
		"recurrenceaction":   "replace",
		"recurrencetype":     "cron",
		"recurrencerule":     "0 9 * * *",
		"recurrencetimezone": "America/Santiago",
		"recurrenceoffset":   "-PT5M",
		"recurrencestart":    "2026-01-01T00:00:00Z",
		// The policy is stated: the zero value is skip.
		"recurrencemisfire": "skip",
	}
	for name, value := range want {
		if got[name] != value {
			t.Errorf("%s = %q, want %q", name, got[name], value)
		}
	}
	if got["recurrenceend"] != "" || got["recurrencecount"] != "" || got["recurrencepriority"] != "" {
		t.Errorf("absent fields sent: %v", got)
	}
}

// The rule constructors map to the wire the way the embedded
// library's rules do.
func TestRules(t *testing.T) {
	cases := map[string]struct {
		rule     ScheduleRule
		wantType string
		wantRule string
	}{
		"cron":     {CronRule("*/5 * * * *"), "cron", "*/5 * * * *"},
		"rrule":    {RRuleRule("FREQ=DAILY"), "rrule", "FREQ=DAILY"},
		"interval": {IntervalRule(90 * time.Minute), "interval", "PT1H30M"},
		"once":     {OnceRule(time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)), "once", "2026-06-01T09:00:00Z"},
	}
	for name, tc := range cases {
		r := &recorder{}
		c := newTestClient(r)
		if err := c.UpsertSchedule(context.Background(), "q", JobSchedule{ID: "s", Rule: tc.rule}); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got := attrs(r.last())
		if got["recurrencetype"] != tc.wantType || got["recurrencerule"] != tc.wantRule {
			t.Errorf("%s: type %q rule %q, want %q %q", name, got["recurrencetype"], got["recurrencerule"], tc.wantType, tc.wantRule)
		}
	}
}

// The misfire policy is the embedded library's enum.
func TestMisfirePolicy(t *testing.T) {
	r := &recorder{}
	c := newTestClient(r)
	if err := c.UpsertSchedule(context.Background(), "q", JobSchedule{
		ID: "s", Rule: IntervalRule(time.Hour), MisfirePolicy: MisfireCatchUp,
	}); err != nil {
		t.Fatal(err)
	}
	if got := attrs(r.last()); got["recurrencemisfire"] != "catch_up" {
		t.Fatalf("misfire %q, want catch_up", got["recurrencemisfire"])
	}
	if err := c.UpsertSchedule(context.Background(), "q", JobSchedule{
		ID: "s", Rule: IntervalRule(time.Hour), MisfirePolicy: MisfirePolicy(99),
	}); err == nil {
		t.Fatal("unknown misfire policy accepted")
	}
}

// ChangeScheduleData is the embedded library's DataChange: one
// call, the Op says how the new data is computed.
func TestDataChange(t *testing.T) {
	r := &recorder{}
	c := newTestClient(r)

	if err := c.ChangeScheduleData(context.Background(), "payments.charges", "renewal-sub-9", DataChange{
		Op: DataPut, Data: []byte(`{"price":4990}`),
	}); err != nil {
		t.Fatal(err)
	}
	w := r.last()
	if w.subject != "schedule.payments.charges" || w.contentType != "application/x-protobuf" ||
		string(w.data) != `{"price":4990}` {
		t.Fatalf("put: %q %q %q", w.subject, w.contentType, w.data)
	}
	if got := attrs(w); got["recurrenceaction"] != "put" || got["recurrencetype"] != "" {
		t.Fatalf("put: %v", got)
	}

	if err := c.ChangeScheduleData(context.Background(), "payments.charges", "renewal-sub-9", DataChange{
		Op: DataPatch, Data: []byte(`{"plan":"business"}`),
	}); err != nil {
		t.Fatal(err)
	}
	w = r.last()
	if w.contentType != "application/json" || string(w.data) != `{"plan":"business"}` {
		t.Fatalf("patch: %q %q", w.contentType, w.data)
	}
	if err := c.ChangeScheduleData(context.Background(), "payments.charges", "renewal-sub-9", DataChange{
		Op: DataPatch, Data: []byte("\x08\x96"),
	}); err == nil {
		t.Fatal("non-JSON patch accepted")
	}

	if err := c.ChangeScheduleData(context.Background(), "payments.charges", "renewal-sub-9", DataChange{
		Op: DataRollback, Revision: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if got := attrs(r.last()); got["recurrenceaction"] != "rollback" || got["recurrencerevision"] != "2" {
		t.Fatalf("rollback: %v", got)
	}

	// Revision 0 restores the one before the current: no
	// revision header at all.
	if err := c.ChangeScheduleData(context.Background(), "payments.charges", "renewal-sub-9", DataChange{
		Op: DataRollback,
	}); err != nil {
		t.Fatal(err)
	}
	if got := attrs(r.last()); got["recurrenceaction"] != "rollback" || got["recurrencerevision"] != "" {
		t.Fatalf("default rollback: %v", got)
	}
	if err := c.ChangeScheduleData(context.Background(), "payments.charges", "renewal-sub-9", DataChange{
		Op: DataRollback, Revision: -1,
	}); err == nil {
		t.Fatal("negative revision accepted")
	}
	if err := c.ChangeScheduleData(context.Background(), "payments.charges", "renewal-sub-9", DataChange{
		Op: DataOp(99),
	}); err == nil {
		t.Fatal("unknown data op accepted")
	}
	// A data change of no schedule is meaningless.
	if err := c.ChangeScheduleData(context.Background(), "payments.charges", "", DataChange{Op: DataPut}); err == nil {
		t.Fatal("empty schedule id accepted")
	}
}

// UpdateScheduleState maps the state enum to the state actions, on
// the same subject as the definitions.
func TestUpdateScheduleState(t *testing.T) {
	r := &recorder{}
	c := newTestClient(r)
	want := map[State]string{
		StateActive:    "resume",
		StatePaused:    "pause",
		StateCancelled: "cancel",
		StateDeleted:   "delete",
	}
	for state, action := range want {
		if err := c.UpdateScheduleState(context.Background(), "payments.charges", "renewal-sub-9", state); err != nil {
			t.Fatal(err)
		}
		w := r.last()
		if w.subject != "schedule.payments.charges" {
			t.Fatalf("%v on %q, want the definition's subject", state, w.subject)
		}
		got := attrs(w)
		if got["recurrenceaction"] != action || got["recurrenceid"] != "renewal-sub-9" {
			t.Fatalf("%v: %v", state, got)
		}
		if w.data != nil {
			t.Fatalf("%v carries a body", state)
		}
	}
	if err := c.UpdateScheduleState(context.Background(), "payments.charges", "renewal-sub-9", State(99)); err == nil {
		t.Fatal("unknown state accepted")
	}
	if err := c.UpdateScheduleState(context.Background(), "payments.charges", "", StatePaused); err == nil {
		t.Fatal("empty schedule id accepted")
	}
}

// The enums name themselves: String is what the wire spells,
// and validity is one bounds check away (iota, contiguous).
func TestEnumStrings(t *testing.T) {
	if got := MisfireSkip.String(); got != "skip" {
		t.Errorf("MisfireSkip: %q", got)
	}
	if got := MisfireRunOnce.String(); got != "run_once" {
		t.Errorf("MisfireRunOnce: %q", got)
	}
	if got := MisfireCatchUp.String(); got != "catch_up" {
		t.Errorf("MisfireCatchUp: %q", got)
	}
	if got := MisfirePolicy(9).String(); got != "MisfirePolicy(9)" {
		t.Errorf("unknown misfire: %q", got)
	}

	if got := DataPut.String(); got != "put" {
		t.Errorf("DataPut: %q", got)
	}
	if got := DataPatch.String(); got != "patch" {
		t.Errorf("DataPatch: %q", got)
	}
	if got := DataRollback.String(); got != "rollback" {
		t.Errorf("DataRollback: %q", got)
	}
	if got := DataOp(9).String(); got != "DataOp(9)" {
		t.Errorf("unknown op: %q", got)
	}

	if got := StateActive.String(); got != "active" {
		t.Errorf("StateActive: %q", got)
	}
	if got := StatePaused.String(); got != "paused" {
		t.Errorf("StatePaused: %q", got)
	}
	if got := StateCancelled.String(); got != "cancelled" {
		t.Errorf("StateCancelled: %q", got)
	}
	if got := StateDeleted.String(); got != "deleted" {
		t.Errorf("StateDeleted: %q", got)
	}
	if got := State(9).String(); got != "State(9)" {
		t.Errorf("unknown state: %q", got)
	}
}

// What the scheduler would reject, the client rejects first.
func TestRejects(t *testing.T) {
	c := newTestClient(&recorder{})
	ctx := context.Background()

	cases := []JobSchedule{
		{ID: ""},                         // no id
		{ID: " id "},                     // padded
		{ID: "a#1"},                      // hash
		{ID: "a|b"},                      // pipe
		{ID: "s", Rule: CronRule("")},    // empty cron
		{ID: "s", Rule: IntervalRule(0)}, // zero interval
		{ID: "s", Rule: ScheduleRule{Type: "bogus"}}, // unknown type
	}
	for i, s := range cases {
		if err := c.UpsertSchedule(ctx, "q", s); err == nil {
			t.Errorf("case %d: accepted", i)
		}
	}
	for _, queue := range []QueueName{"", "payments.*", "schedule.x", "a..b", "a b"} {
		if err := c.UpsertSchedule(ctx, queue, JobSchedule{ID: "s", Rule: OnceRule(time.Time{})}); err == nil {
			t.Errorf("queue %q accepted", queue)
		}
	}
	// An empty once rule fires now: valid.
	if err := c.UpsertSchedule(ctx, "q", JobSchedule{ID: "s", Rule: OnceRule(time.Time{})}); err != nil {
		t.Fatalf("OnceRule(zero): %v", err)
	}
}

// Close on a client without a connection is a no-op, not a
// panic.
func TestCloseWithoutConnection(t *testing.T) {
	if err := newTestClient(&recorder{}).Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

// The event id is a UUID v4: unique without a counter, and
// unguessable.
func TestEventIDIsUUIDv4(t *testing.T) {
	r := &recorder{}
	c := newTestClient(r)
	for i := 0; i < 50; i++ {
		if err := c.UpsertSchedule(context.Background(), "q", JobSchedule{
			ID: "s", Rule: IntervalRule(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		id := r.last().id
		if len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
			t.Fatalf("event id %q is not a UUID", id)
		}
		if id[14] != '4' {
			t.Fatalf("event id %q is not a v4 UUID", id)
		}
		if id[19] != '8' && id[19] != '9' && id[19] != 'a' && id[19] != 'b' {
			t.Fatalf("event id %q is not a variant-10 UUID", id)
		}
		seen[id] = true
	}
	if len(seen) != 50 {
		t.Fatalf("ids repeated: %d unique of 50", len(seen))
	}
}

var seen = map[string]bool{}

// Occurrences are read back, plain events are told apart.
func TestParseOccurrence(t *testing.T) {
	occ, ok, err := ParseOccurrence(map[string]string{
		"Ce-Hydraschedule":   "renewal-sub-9",
		"CE-HYDRAOCCURRENCE": "2026-06-01T09:00:00Z",
		"ce-hydrarevision":   "3",
		"ce-hydratrace":      "abc",
	})
	if err != nil || !ok {
		t.Fatalf("ok %v err %v", ok, err)
	}
	if occ.Schedule != "renewal-sub-9" || occ.Revision != 3 || occ.Trace != "abc" {
		t.Fatalf("occurrence %+v", occ)
	}

	if _, ok, err := ParseOccurrence(map[string]string{"ce-id": "plain"}); ok || err != nil {
		t.Fatalf("plain event: ok %v err %v, want false, nil", ok, err)
	}
	if _, _, err := ParseOccurrence(map[string]string{"hydraschedule": "s", "hydraoccurrence": "nope"}); err == nil {
		t.Fatal("bad hydraoccurrence accepted")
	}
}
