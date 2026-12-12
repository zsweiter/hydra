module github.com/zsweiter/hydra/gateway/client

go 1.27.3

require (
	github.com/nats-io/nats.go v1.56.0
	github.com/nats-io/nkeys v0.5.1
	github.com/nats-io/nuid v1.0.1
	// Its contract package only: definitions as the scheduler reads them.
	github.com/zsweiter/hydra v0.3.0
)

// Tests only: they run the client against the gateway.
require (
	github.com/nats-io/jwt/v2 v2.9.1
	github.com/zsweiter/hydra/gateway/http v0.3.0
)

require (
	github.com/klauspost/compress v1.20.0 // indirect
	github.com/oklog/ulid/v2 v2.1.1 // indirect
	github.com/teambition/rrule-go v1.8.2 // indirect
	golang.org/x/crypto v0.58.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
)
