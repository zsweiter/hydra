// Package e2e holds the drivers of hydra-scheduler's end-to-end
// tests and benchmarks, each a command run by a script against a
// scheduler and a broker in Docker:
//
//	scheduler  every occurrence once, on time (scripts/e2e.sh, make e2e)
//	ackflow    acks, retries and terminations (make e2e-ackflow)
//	rules      calendar rules under load (scripts/bench-scheduler.sh)
//	sustain    a sustained load of interval schedules (bench-scheduler)
//	transport  the Go client over NATS and HTTP (make e2e-transport)
package e2e
