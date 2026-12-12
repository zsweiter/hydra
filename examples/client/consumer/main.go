// A payments consumer for hydra-scheduler: a plain JetStream
// consumer on the app's own subjects. It never sees definitions,
// only occurrences (and the app's other events); their hydra
// attributes, read with the contract package, say which schedule
// fired, when it was due and which revision produced it.
//
// The one producer-like thing it does is the once-rule chain:
// when a renewal is charged, it schedules the next one with the
// same id, through the Go client (over HTTP or NATS, whichever
// the scheduler takes).
//
// Run: go run ./client/consumer   (NATS_URL, GATEWAY_URL optional)
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/zsweiter/hydra/contract"
	hydra_client "github.com/zsweiter/hydra/gateway/client"
)

type subscription struct {
	ID    string `json:"id"`
	Plan  string `json:"plan"`
	Price int    `json:"price_cents"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	natsURL := env("NATS_URL", "nats://127.0.0.1:4222")

	// Scheduling the next renewal is a producer's call, so the
	// consumer holds a client too.
	opts := []hydra_client.Option{hydra_client.WithNATS(natsURL)}
	if url := os.Getenv("GATEWAY_URL"); url != "" {
		opts = append(opts, hydra_client.WithGateway(url))
	}
	scheduler, err := hydra_client.Connect(ctx, opts...)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := scheduler.Close(); err != nil {
			log.Print(err)
		}
	}()

	nc, err := nats.Connect(natsURL, nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1))
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := nc.Drain(); err != nil {
			log.Print(err)
		}
	}()
	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatal(err)
	}

	// Occurrences arrive on the app's own subjects
	// (payments.charges, payments.dunning), in the app's stream.
	// Definitions, if sent over NATS, live under schedule.> in a
	// stream of their own that this consumer never reads.
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: "PAYMENTS", Subjects: []string{"payments.>"},
	}); err != nil {
		log.Fatal(err)
	}
	cons, err := js.CreateOrUpdateConsumer(ctx, "PAYMENTS", jetstream.ConsumerConfig{
		Durable: "billing", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: "payments.>",
	})
	if err != nil {
		log.Fatal(err)
	}

	cc, err := cons.Consume(func(m jetstream.Msg) {
		defer func() {
			if err := m.Ack(); err != nil {
				log.Print(err)
			}
		}()

		attrs := map[string]string{}
		for k, v := range m.Headers() {
			if name, ok := contract.NATS.Attribute(k); ok && len(v) > 0 {
				attrs[name] = v[0]
			}
		}
		occ, ok, err := contract.ParseOccurrence(attrs)
		if err != nil {
			log.Printf("bad occurrence on %s: %v", m.Subject(), err)
			return
		}
		if !ok {
			log.Printf("event on %s: not an occurrence", m.Subject())
			return
		}

		var sub subscription
		if err := json.Unmarshal(m.Data(), &sub); err != nil {
			log.Printf("%s: data is not a subscription: %v", occ.Schedule, err)
			return
		}

		switch m.Subject() {
		case "payments.charges":
			// attrs["id"], the occurrence's event id, is stable
			// across redeliveries: charge idempotently by it.
			log.Printf("charging %s %d cents (plan %s, due %s, revision %d)",
				sub.ID, sub.Price, sub.Plan, occ.At.Format(time.RFC3339), occ.Revision)
			charge(attrs[contract.AttrID], sub)

			// The next renewal, in 30 days, with the same id: the
			// once rule ended, so this is the next revision.
			_, err := scheduler.UpsertSchedule(ctx, "payments.charges", hydra_client.JobSchedule{
				ID:    occ.Schedule,
				Rule:  hydra_client.OnceRule(time.Now().Add(30 * 24 * time.Hour)),
				Data:  m.Data(),
				Group: occ.Group,
			})
			if err != nil {
				log.Printf("schedule the next renewal of %s: %v", sub.ID, err)
			}

		case "payments.dunning":
			log.Printf("dunning sweep due %s", occ.At.Format(time.RFC3339))

		default:
			log.Printf("occurrence on %s (schedule %s)", m.Subject(), occ.Schedule)
		}
	})
	if err != nil {
		log.Fatal(err)
	}
	defer cc.Stop()

	log.Printf("billing consumer running; scheduling over %s", scheduler.Transport())
	<-ctx.Done()
}

// charge is your payment gateway call, idempotent by key.
func charge(key string, sub subscription) {}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
