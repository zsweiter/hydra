package httpgateway

import (
	"cmp"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The description and the routes agree: every operation a
// gateway describes is served, by the pattern of its method and
// path, and every route served is described.
func TestOpenAPIMatchesRoutes(t *testing.T) {
	queueGW, err := New(FromQueue(startQueue(t)), WithInsecure(), WithBasePath("/hydra"))
	if err != nil {
		t.Fatal(err)
	}
	bridgeGW := newBridgeHarness(t, BridgeConfig{}).gw

	param := regexp.MustCompile(`\{[^}]+\}`)
	described := map[string]bool{} // operations across both, method path
	for name, g := range map[string]*Gateway{"queue": queueGW, "bridge": bridgeGW} {
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, httptest.NewRequest("GET", g.base+"/v1/openapi.json", nil))
		if rec.Code != 200 {
			t.Fatalf("%s: GET openapi.json = %d", name, rec.Code)
		}
		var doc struct {
			Servers []struct{ URL string }
			Paths   map[string]map[string]json.RawMessage
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
			t.Fatal(err)
		}
		if want := cmp.Or(g.base, "/"); len(doc.Servers) != 1 || doc.Servers[0].URL != want {
			t.Fatalf("%s: servers %v, want %s", name, doc.Servers, want)
		}

		matched := map[string]bool{}
		for path, item := range doc.Paths {
			for method := range item {
				if !slices.Contains(operationMethods, method) {
					continue
				}
				m := strings.ToUpper(method)
				described[m+" "+path] = true
				r := httptest.NewRequest(m, param.ReplaceAllString(path, "x"), nil)
				_, pattern := g.mux.Handler(r)
				if pattern == "" || !strings.HasPrefix(pattern, m+" ") {
					t.Errorf("%s: %s %s is described but not served", name, m, path)
					continue
				}
				matched[pattern] = true
			}
		}
		for _, p := range g.patterns {
			if !matched[p] {
				t.Errorf("%s: %s is served but not described", name, p)
			}
		}
	}

	// The full description has no operation neither serves.
	var full struct {
		Paths map[string]map[string]json.RawMessage
	}
	if err := json.Unmarshal(OpenAPI(), &full); err != nil {
		t.Fatal(err)
	}
	for path, item := range full.Paths {
		for method := range item {
			if slices.Contains(operationMethods, method) && !described[strings.ToUpper(method)+" "+path] {
				t.Errorf("%s %s is served by no backend", strings.ToUpper(method), path)
			}
		}
	}
}

// The description is behind authentication, like every route.
func TestOpenAPIAuthenticated(t *testing.T) {
	auth, err := NewAuthenticator(AuthConfig{Users: []User{{User: "a", Password: "b"}}})
	if err != nil {
		t.Fatal(err)
	}

	g, _ := New(FromQueue(startQueue(t)), WithAuthenticator(auth))
	srv := httptest.NewServer(g)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/v1/openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 401 {
		t.Fatalf("unauthenticated GET = %d, want 401", resp.StatusCode)
	}
}

// The ping answers without credentials, and only GET and HEAD.
func TestPingUnauthenticated(t *testing.T) {
	auth, err := NewAuthenticator(AuthConfig{Users: []User{{User: "a", Password: "b"}}})
	if err != nil {
		t.Fatal(err)
	}

	g, _ := New(FromQueue(startQueue(t)), WithAuthenticator(auth), WithBasePath("/hydra"))
	srv := httptest.NewServer(g)
	defer srv.Close()
	for _, tc := range []struct {
		method string
		want   int
		body   string
	}{{"GET", 200, "pong"}, {"HEAD", 200, ""}, {"POST", 405, "method not allowed\n"}} {
		req, _ := http.NewRequest(tc.method, srv.URL+"/hydra/v1/ping", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		if err := resp.Body.Close(); err != nil {
			t.Fatal(err)
		}

		if resp.StatusCode != tc.want || string(b) != tc.body {
			t.Fatalf("%s ping = %d %q, want %d %q", tc.method, resp.StatusCode, b, tc.want, tc.body)
		}
	}

	if resp, err := http.Get(srv.URL + "/v1/ping"); err != nil || resp.StatusCode != 404 {
		t.Fatalf("ping outside the base path: %v %v", resp.StatusCode, err)
	}
}
