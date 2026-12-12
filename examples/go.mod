module github.com/zsweiter/hydra/examples

go 1.27.3

require (
	github.com/zsweiter/hydra v0.3.0
	github.com/zsweiter/hydra/gateway/client v0.3.0
	github.com/zsweiter/hydra/gateway/http v0.3.0
)

require (
	github.com/klauspost/compress v1.20.0 // indirect
	github.com/nats-io/nats.go v1.54.0
	github.com/nats-io/nkeys v0.4.16 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	github.com/oklog/ulid/v2 v2.1.1 // indirect
	github.com/teambition/rrule-go v1.8.2 // indirect
	golang.org/x/crypto v0.57.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
)

replace github.com/zsweiter/hydra => ../
