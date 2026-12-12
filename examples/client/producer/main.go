// A payments producer for hydra-scheduler, with the Go client:
// subscriptions that charge on their renewal day, and a daily
// retry sweep for the failed ones. The occurrences come back on
// the app's own subjects, where a plain consumer charges (see
// ../consumer).
//
// The same code runs against either image: given the gateway and
// NATS, Connect pings the gateway and writes over HTTP if it
// answers (the -http image with GATEWAY_ADDR), over NATS
// otherwise. Over HTTP each call answers what the scheduler did;
// over NATS, that the stream took it (EffectAccepted).
//
// Run: go run ./client/producer   (NATS_URL, GATEWAY_URL; either)
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	hydra_client "github.com/zsweiter/hydra/gateway/client"
)

type subscription struct {
	ID    string `json:"id"`
	Plan  string `json:"plan"`
	Price int    `json:"price_cents"`
}

func main() {
	ctx := context.Background()

	var opts []hydra_client.Option
	if url := os.Getenv("NATS_URL"); url != "" {
		opts = append(opts, hydra_client.WithNATS(url))
	}
	if url := os.Getenv("GATEWAY_URL"); url != "" {
		opts = append(opts, hydra_client.WithGateway(url))
	}
	if len(opts) == 0 {
		opts = append(opts, hydra_client.WithNATS("nats://127.0.0.1:4222"))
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
	log.Printf("writing over %s", scheduler.Transport())

	must := func(what string, r hydra_client.Result, err error) {
		if err != nil {
			log.Fatalf("%s: %v", what, err)
		}
		log.Printf("%s: %s", what, r.Effect)
	}

	// A new subscription: it charges on its renewal day, in 30
	// days, on payments.charges. Once rules chain: when this
	// occurrence is charged, the consumer schedules the next one
	// with the same id. Upsert is idempotent by id: resending
	// changes nothing.
	sub := subscription{ID: "sub-9", Plan: "pro", Price: 1990}
	id := "renewal-" + sub.ID
	r, err := scheduler.UpsertSchedule(ctx, "payments.charges", hydra_client.JobSchedule{
		ID:    id,
		Rule:  hydra_client.OnceRule(time.Now().Add(30 * 24 * time.Hour)),
		Data:  mustJSON(sub),
		Group: "tenant-7",
	})
	must("first renewal of "+sub.ID, r, err)

	// The daily sweep for failed charges: every day at 10:00 in
	// Santiago, five minutes early.
	r, err = scheduler.UpsertSchedule(ctx, "payments.dunning", hydra_client.JobSchedule{
		ID: "dunning",
		Rule: hydra_client.CronRule("0 10 * * *").
			WithTimezone("America/Santiago").
			WithOffset(-5 * time.Minute),
		Data: mustJSON(map[string]string{"sweep": "failed-charges"}),
	})
	must("daily dunning sweep", r, err)

	// The customer upgrades: only the data changes. The rule, the
	// next renewal and the state are kept.
	r, err = scheduler.ChangeScheduleData(ctx, "payments.charges", id, hydra_client.DataChange{
		Op:   hydra_client.DataPut,
		Data: mustJSON(subscription{ID: sub.ID, Plan: "business", Price: 4990}),
	})
	must("re-priced "+sub.ID, r, err)

	// One field changes: a JSON Merge Patch keeps the rest.
	r, err = scheduler.ChangeScheduleData(ctx, "payments.charges", id, hydra_client.DataChange{
		Op:   hydra_client.DataPatch,
		Data: mustJSON(map[string]string{"currency": "CLP"}),
	})
	must("currency of "+sub.ID, r, err)

	// A change went out wrong: back to the previous revision's data.
	r, err = scheduler.ChangeScheduleData(ctx, "payments.charges", id, hydra_client.DataChange{Op: hydra_client.DataRollback})
	must("rolled back "+sub.ID, r, err)

	// Over HTTP the scheduler can be read too.
	if scheduler.Transport() == hydra_client.TransportHTTP {
		sch, err := scheduler.GetSchedule(ctx, "payments.charges", id)
		if err != nil {
			log.Fatal(err)
		}
		next := "none"
		if sch.NextRunAt != nil {
			next = sch.NextRunAt.Format(time.RFC3339)
		}
		log.Printf("%s: %s, next at %s, revision %d", sch.ID, sch.Status, next, sch.Revision)
	}

	// The tenant's card is flagged for review: its whole group
	// pauses, and resumes once cleared.
	r, err = scheduler.PauseGroup(ctx, "payments.charges", "tenant-7")
	must("paused tenant-7", r, err)
	r, err = scheduler.ResumeGroup(ctx, "payments.charges", "tenant-7")
	must("resumed tenant-7", r, err)

	// The customer leaves: cancelled, kept as history.
	// (RemoveSchedule deletes it and its history.)
	r, err = scheduler.CancelSchedule(ctx, "payments.charges", id)
	must("cancelled "+sub.ID, r, err)
}

// mustJSON marshals data or panics: it only fails on
// unmarshalable types, a programming error.
func mustJSON(data any) []byte {
	b, err := json.Marshal(data)
	if err != nil {
		panic(err)
	}
	return b
}
