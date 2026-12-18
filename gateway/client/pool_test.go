package client

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Concurrent calls reuse the connections of the default client,
// instead of opening one per call as http.DefaultClient does past
// two concurrent callers.
func TestDefaultClientReusesConnections(t *testing.T) {
	var conns atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/ping" {
			_, _ = w.Write([]byte("pong"))
			return
		}
		time.Sleep(time.Millisecond) // so the calls overlap
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"capabilities":["schedules"]}`))
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	ctx := context.Background()
	scheduler, err := Connect(ctx, WithGateway(srv.URL))
	if err != nil {
		t.Fatal(err)
	}

	const callers, calls = 16, 20
	var wg sync.WaitGroup
	for range callers {
		wg.Go(func() {
			for range calls {
				if _, err := scheduler.Capabilities(ctx); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if n := conns.Load(); n > callers+1 { // +1: the ping's, if not reused
		t.Errorf("%d connections for %d concurrent callers", n, callers)
	}

	if err := scheduler.Close(); err != nil {
		t.Fatal(err)
	}
}
