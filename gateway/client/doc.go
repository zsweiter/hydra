// Package client is the Go client of a hydra scheduler:
// one served by its HTTP gateway (github.com/zsweiter/hydra/gateway/http),
// an embedded queue run as a microservice or hydra-scheduler's
// -http images, or hydra-scheduler taking definitions from the
// broker.
//
// It speaks the scheduler's own language: the methods of the
// embedded library's Producer (UpsertSchedule, PauseSchedule,
// ChangeScheduleData, PauseGroup...) and the types of the NATS SDK
// (JobSchedule, CronRule, DataChange...), so moving between them
// changes the constructor, not the calls. Import it as hydra_client:
//
//	import hydra_client "github.com/zsweiter/hydra/gateway/client"
//
//	scheduler, err := hydra_client.Connect(ctx,
//		hydra_client.WithNATS("nats://nats:4222"),
//		hydra_client.WithGateway("https://hydra:9000"),
//		hydra_client.WithCredsFile("app.creds"))
//	defer scheduler.Close()
//	r, err := scheduler.UpsertSchedule(ctx, "reminders", hydra_client.JobSchedule{
//		ID:    "renewal-9",
//		Rule:  hydra_client.CronRule("0 9 * * *").WithTimezone("America/Santiago"),
//		Data:  []byte(`{"subscription":9}`),
//		Group: "tenant-7",
//	})
//
// A hydra-scheduler takes definitions over HTTP or from the
// broker, never both. Given both endpoints, Connect pings the
// gateway (GET /v1/ping) and uses it if it answers, else NATS
// (see Transport), so the same code works with either. Over NATS
// a change is published as the definition the gateway would
// build, and answers EffectAccepted once the stream stored it;
// reads need the gateway.
//
// It authenticates as a NATS client does, with the same
// credentials on both transports: a token, a user and password,
// an NKey seed or a .creds file (requests to the gateway are then
// signed, see docs/GATEWAY.md), or a client certificate through
// WithHTTPClient.
//
// Errors are *Error, which matches ErrInvalid, ErrNotFound,
// ErrConflict... with errors.Is. Nothing is retried: every change
// is idempotent, so retrying one is safe, and Error.RetryAfter
// says when an unavailable gateway asks for it.
//
// The client depends on github.com/nats-io/nats.go and hydra's
// contract package, not on the gateway.
package client
