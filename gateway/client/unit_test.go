package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestISODuration(t *testing.T) {
	for d, want := range map[time.Duration]string{
		time.Hour: "PT1H", 90 * time.Minute: "PT1H30M", 1500 * time.Millisecond: "PT1.5S",
		0: "PT0S", -5 * time.Minute: "-PT5M", 26*time.Hour + time.Second: "PT26H1S",
	} {
		if got := isoDuration(d); got != want {
			t.Errorf("isoDuration(%s) = %s, want %s", d, got, want)
		}
		if back, err := parseISODuration(want); err != nil || back != d {
			t.Errorf("parseISODuration(%s) = %s, %v", want, back, err)
		}
	}
	if d, err := parseISODuration("P1DT2H"); err != nil || d != 26*time.Hour {
		t.Errorf("P1DT2H = %s, %v", d, err)
	}
	for _, bad := range []string{"", "P", "1H", "PT1D", "P1H", "PTxS"} {
		if _, err := parseISODuration(bad); err == nil {
			t.Errorf("parseISODuration(%q) accepted", bad)
		}
	}
}

// A rule goes out as the gateway reads it and comes back the same.
func TestRuleWire(t *testing.T) {
	at := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, r := range []ScheduleRule{
		CronRule("0 9 * * *").WithTimezone("America/Santiago").WithEndAt(at),
		IntervalRule(90 * time.Minute).WithStartAt(at),
		OnceRule(at),
		RRuleRule("FREQ=DAILY"),
	} {
		w, err := r.wire()
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(w)
		var back ScheduleRule
		if err := json.Unmarshal(b, &back); err != nil {
			t.Fatal(err)
		}
		if bb, _ := json.Marshal(back); string(bb) != mustJSON(r) {
			t.Errorf("%s: came back %s", b, bb)
		}
	}
	if _, err := (ScheduleRule{Type: ScheduleTypeInterval}).wire(); err == nil {
		t.Error("interval without Interval accepted")
	}
}

func mustJSON(v any) string { b, _ := json.Marshal(v); return string(b) }

// Answers that are not the gateway's (a proxy, a wrong base
// path) still become an *Error by their status.
func TestForeignErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/capabilities":
			w.Header().Set("Retry-After", "7")
			http.Error(w, "upstream down", http.StatusServiceUnavailable)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	s, err := Connect(t.Context(), WithGateway(srv.URL), WithTransport(TransportHTTP))
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Capabilities(t.Context())
	var e *Error
	if !errors.As(err, &e) || !errors.Is(err, ErrUnavailable) || e.RetryAfter != 7*time.Second || e.Message != "upstream down" {
		t.Fatalf("503: %#v", err)
	}
	if _, err := s.GetSchedule(t.Context(), "q", "a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("404: %v", err)
	}
}

func TestConnectChecks(t *testing.T) {
	for _, u := range []string{"hydra:9000", "ftp://h", "http://h/?a=1", "http://"} {
		if _, err := Connect(t.Context(), WithGateway(u)); err == nil {
			t.Errorf("Connect(%q) accepted", u)
		}
	}
	if _, err := Connect(t.Context(), WithGateway("http://h"), WithNKey([]byte("SAAA"))); err == nil {
		t.Error("bad seed accepted")
	}
	if _, err := Connect(t.Context(), WithGateway("http://h"), WithCreds([]byte("nothing"))); err == nil {
		t.Error("bad creds accepted")
	}
}
