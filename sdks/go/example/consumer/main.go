// A payments consumer for hydra-scheduler: the consumer of a
// lifetime. It is a plain JetStream consumer on the app's own
// subjects; it never sees definitions, only occurrences (plus
// the app's own events). The hydra headers say which schedule
// fired, when it was due and which revision produced it.
//
// The one producer-like thing it does is the once-rule chain:
// when a renewal is charged, it schedules the next one with the
// same id. The previous once rule ended when it fired, so the
// new upsert starts revision 2, and so on. A subscription stops
// charging when its schedule is paused, cancelled or deleted by
// the producer.
//
// Run: go run ./example/consumer   (NATS_URL env; JetStream)
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"hydra-sdk-go" // the copied hydra.go: rename the import to taste
)

type subscription struct {
	ID    string `json:"id"`
	Plan  string `json:"plan"`
	Price int    `json:"price_cents"`
}

func main() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	// The producer half: scheduling the next renewal is a
	// producer-side action, so the consumer holds a client too.
	producer, err := hydra.Connect(hydra.Config{URL: env("NATS_URL", "nats://127.0.0.1:4222")})
	if err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	nc, err := nats.Connect(env("NATS_URL", "nats://127.0.0.1:4222"), nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1))
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Drain()
	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatal(err)
	}

	// Occurrences arrive on the app's own subjects
	// (payments.charges, payments.dunning): put those subjects
	// in your application stream; definitions live under
	// schedule.> in a stream of their own, and this consumer
	// never reads that one.
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     "PAYMENTS",
		Subjects: []string{"payments.>"},
	}); err != nil {
		log.Fatal(err)
	}
	cons, err := js.CreateOrUpdateConsumer(ctx, "PAYMENTS", jetstream.ConsumerConfig{
		Durable:       "billing",
		AckPolicy:     jetstream.AckExplicitPolicy,
		FilterSubject: "payments.>",
	})
	if err != nil {
		log.Fatal(err)
	}

	renew := func(sub subscription) {
		err := producer.UpsertSchedule(ctx, "payments.charges", hydra.JobSchedule{
			ID:   "renewal-" + sub.ID,
			Rule: hydra.OnceRule(time.Now().Add(30 * 24 * time.Hour)),
			Data: mustJSON(sub),
		})
		if err != nil {
			log.Printf("schedule next renewal of %s: %v", sub.ID, err)
		}
	}

	_, err = cons.Consume(func(m jetstream.Msg) {
		defer m.Ack()

		occ, ok, err := hydra.ParseOccurrence(headerMap(m))
		if err != nil {
			log.Printf("bad occurrence headers on %s: %v", m.Subject(), err)
			return
		}
		if !ok {
			log.Printf("event on %s: not an occurrence", m.Subject())
			return
		}
		id := first(headerMap(m), "id") // the occurrence's event id, stable across redeliveries

		var sub subscription
		if err := json.Unmarshal(m.Data(), &sub); err != nil {
			log.Printf("%s: data is not a subscription: %v", id, err)
			return
		}

		switch m.Subject() {
		case "payments.charges":
			log.Printf("charging %s %d cents (plan %s, due %s, revision %d)",
				sub.ID, sub.Price, sub.Plan, occ.At.Format(time.RFC3339), occ.Revision)
			charge(sub)
			// The next renewal, in 30 days. Same schedule id:
			// the once rule ended, so this is revision 2.
			renew(sub)

		case "payments.dunning":
			log.Printf("dunning sweep: retrying the failed charges of %s", sub.ID)
			// A charge that failed again schedules a once rule
			// three days out, and so on until the retries run
			// out and the producer pauses or cancels.
			charge(sub)

		default:
			log.Printf("event on %s (schedule %s)", m.Subject(), occ.Schedule)
		}
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("billing consumer running")
	<-ctx.Done()
}

// charge is your payment gateway call.
func charge(sub subscription) {}

// mustJSON marshals data or panics: it only fails on
// unmarshalable types, which is a programming error.
func mustJSON(data any) []byte {
	b, err := json.Marshal(data)
	if err != nil {
		panic(err)
	}
	return b
}

// headerMap flattens a message's headers to name=value.
func headerMap(m jetstream.Msg) map[string]string {
	out := make(map[string]string, len(m.Headers()))
	for k, vs := range m.Headers() {
		if len(vs) > 0 {
			out[k] = vs[0]
		}
	}
	return out
}

// first reads a header without case.
func first(headers map[string]string, name string) string {
	for k, v := range headers {
		if strings.EqualFold(k, name) {
			return v
		}
	}
	return ""
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
