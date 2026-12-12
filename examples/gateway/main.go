// Command gateway runs an embedded hydra queue as a microservice:
// its schedules, groups, jobs and dead letters over HTTP, with
// the workers in the same process.
//
//	HYDRA_AUTH=auth.json go run ./gateway
//	curl -u app:secret -X PUT localhost:8080/v1/queues/emails/schedules/digest \
//	  -d '{"rule":{"type":"cron","expression":"0 9 * * *"},"data":{"to":"team"}}'
//
// auth.json uses nats-server's field names, e.g.
//
//	{"users":[{"user":"app","password":"secret",
//	  "permissions":{"publish":{"allow":["schedule.emails","$HYDRA.>"]}}}]}
//
// Without HYDRA_AUTH it serves without authentication, for a
// local try only.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	hydra "github.com/zsweiter/hydra"
	httpgateway "github.com/zsweiter/hydra/gateway/http"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Storage defaults to memory: use storage/sqlite, redis or
	// postgres to keep schedules and jobs across restarts.
	q := hydra.New(hydra.Config{MinWorkers: 2, MaxWorkers: 8, BatchSize: 10, LeaseTTL: time.Minute})
	q.Handle("emails", func(ctx context.Context, job *hydra.Job) error {
		log.Printf("sending %s: %s", job.ID, job.Data)
		return nil
	})
	if err := q.Start(ctx); err != nil {
		log.Fatal(err)
	}

	opts := []httpgateway.Option{}
	if path := os.Getenv("HYDRA_AUTH"); path != "" {
		cfg, err := httpgateway.LoadAuthConfig(path)
		if err != nil {
			log.Fatal(err)
		}
		auth, err := httpgateway.NewAuthenticator(*cfg)
		if err != nil {
			log.Fatal(err)
		}
		opts = append(opts, httpgateway.WithAuthenticator(auth))
	} else {
		log.Print("no HYDRA_AUTH: serving without authentication")
		opts = append(opts, httpgateway.WithInsecure())
	}

	gw, err := httpgateway.New(httpgateway.FromQueue(q), opts...)
	if err != nil {
		log.Fatal(err)
	}

	srv := &http.Server{Addr: ":8080", Handler: gw, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		closing, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(closing); err != nil {
			log.Print(err)
		}
		if err := q.Stop(closing); err != nil {
			log.Print(err)
		}
	}()
	log.Printf("serving %v on %s", gw.Capabilities(), srv.Addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
