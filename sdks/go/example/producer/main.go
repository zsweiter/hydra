// A payments producer for hydra-scheduler: subscriptions that
// charge on their renewal day, and a daily retry sweep for the
// failed ones. It publishes definitions only; the occurrences
// come back on the app's own subjects, where a plain consumer
// charges (see ../consumer).
//
// Copy this file and the sdk's hydra.go (../../hydra.go) into
// your project: the API is the embedded hydra library's
// producer, over the broker. Three calls: UpsertSchedule,
// ChangeScheduleData, UpdateScheduleState.
//
// Run: go run ./example/producer   (NATS_URL env; JetStream)
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"hydra-sdk-go" // the copied hydra.go: rename the import to taste
)

type subscription struct {
	ID    string `json:"id"`
	Plan  string `json:"plan"`
	Price int    `json:"price_cents"`
}

func main() {
	ctx := context.Background()

	c, err := hydra.Connect(hydra.Config{URL: env("NATS_URL", "nats://127.0.0.1:4222")})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	// A new subscription: it charges on its renewal day, in 30
	// days, on payments.charges. Once rules chain: when this
	// occurrence is charged, the consumer schedules the next
	// one with the same id (see ../consumer). Upsert is
	// idempotent by id: resending changes nothing.
	sub := subscription{ID: "sub-9", Plan: "pro", Price: 1990}
	err = c.UpsertSchedule(ctx, "payments.charges", hydra.JobSchedule{
		ID:   "renewal-" + sub.ID,
		Rule: hydra.OnceRule(time.Now().Add(30 * 24 * time.Hour)),
		Data: mustJSON(sub),
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("scheduled the first renewal of %s", sub.ID)

	// The daily sweep for failed charges: every day at 10:00
	// in Santiago, five minutes early, with the occurrences
	// spread over the hour so a fleet of schedulers does not
	// charge in unison.
	err = c.UpsertSchedule(ctx, "payments.dunning", hydra.JobSchedule{
		ID: "dunning",
		Rule: hydra.CronRule("0 10 * * *").
			WithTimezone("America/Santiago").
			WithOffset(-5 * time.Minute),
		Data: mustJSON(map[string]string{"sweep": "failed-charges"}),
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("scheduled the daily dunning sweep")

	// The customer upgrades: only the price changes, so only
	// the data changes. The rule, the next renewal date and the
	// state are kept; the next occurrence carries the new
	// price.
	err = c.ChangeScheduleData(ctx, "payments.charges", "renewal-"+sub.ID, hydra.DataChange{
		Op:   hydra.DataPut,
		Data: mustJSON(subscription{ID: sub.ID, Plan: "business", Price: 4990}),
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("re-priced %s to business", sub.ID)

	// A member field changes: a merge patch, so the rest of the
	// data is kept as it is.
	err = c.ChangeScheduleData(ctx, "payments.charges", "renewal-"+sub.ID, hydra.DataChange{
		Op:   hydra.DataPatch,
		Data: mustJSON(map[string]string{"currency": "CLP"}),
	})
	if err != nil {
		log.Fatal(err)
	}

	// A change went out wrong: restore the data of the revision
	// before the current one.
	err = c.ChangeScheduleData(ctx, "payments.charges", "renewal-"+sub.ID, hydra.DataChange{
		Op: hydra.DataRollback,
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("rolled back %s", sub.ID)

	// A card flagged for review: nothing fires until it resumes,
	// and whatever was due while paused is skipped.
	err = c.UpdateScheduleState(ctx, "payments.charges", "renewal-"+sub.ID, hydra.StatePaused)
	if err != nil {
		log.Fatal(err)
	}
	err = c.UpdateScheduleState(ctx, "payments.charges", "renewal-"+sub.ID, hydra.StateActive)
	if err != nil {
		log.Fatal(err)
	}

	// The customer cancels: the schedule and its history are
	// gone. (Use StateCancelled instead to keep it as history.)
	err = c.UpdateScheduleState(ctx, "payments.charges", "renewal-"+sub.ID, hydra.StateDeleted)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("cancelled %s", sub.ID)
}

// mustJSON marshals data or panics: it only fails on
// unmarshalable types, which is a programming error.
func mustJSON(data any) []byte {
	b, err := json.Marshal(data)
	if err != nil {
		panic(err)
	}
	return b
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
