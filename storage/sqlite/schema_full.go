//go:build !hydra_scheduler

package sqlite

// schedulerOnly is false when the storage is built for the
// embedded library, which uses the whole schema: jobs, workers,
// queue pausing and dead letters included. The default build,
// so an application linking storage/sqlite gets everything.
const schedulerOnly = false
