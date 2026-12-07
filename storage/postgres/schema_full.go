//go:build !hydra_scheduler

package postgres

// schedulerOnly is false when the storage is built for the
// embedded library, which uses the whole schema: jobs, workers,
// queue pausing and dead letters included. The default build,
// so an application linking storage/postgres gets everything.
const schedulerOnly = false
