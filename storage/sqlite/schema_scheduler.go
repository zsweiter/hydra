//go:build hydra_scheduler

package sqlite

// schedulerOnly is true when the storage is built for
// hydra-scheduler with the hydra_scheduler tag: the migration
// then creates only what a scheduler-only deployment uses
// (schedules, the delivery outbox and instance membership), and
// not the worker tables that would read as dead weight in its
// schema. A database created this way is completed by the first
// full build that opens it: every CREATE TABLE is IF NOT
// EXISTS, so the embedded library adds what is missing.
const schedulerOnly = true
