package hydra

import (
	"context"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/internal/rule"
	"github.com/zsweiter/hydra/storage"
)

type (
	Job            = domain.Job
	JobSchedule    = domain.JobSchedule
	QueueName      = domain.QueueName
	ScheduleRule   = domain.ScheduleRule
	ScheduleType   = domain.ScheduleType
	BackoffPolicy  = domain.BackoffPolicy
	BackoffType    = domain.BackoffType
	JobStatus      = domain.JobStatus
	ScheduleStatus = domain.ScheduleStatus
	MisfirePolicy  = domain.MisfirePolicy
)

const (
	StatusPending    = domain.StatusPending
	StatusProcessing = domain.StatusProcessing
	StatusCompleted  = domain.StatusCompleted
	StatusFailed     = domain.StatusFailed
	StatusDeadLetter = domain.StatusDeadLetter
)

const (
	ScheduleActive   = domain.ScheduleActive
	SchedulePaused   = domain.SchedulePaused
	ScheduleFinished = domain.ScheduleFinished

	// ScheduleCancelled marks a removed schedule kept as history
	// (and as a tombstone for versioned upserts).
	ScheduleCancelled = domain.ScheduleCancelled

	// ScheduleArchived marks a past revision of a schedule,
	// kept as history under its own ID after a replacement.
	ScheduleArchived = domain.ScheduleArchived
)

// ErrStaleVersion is returned by UpsertSchedule when the stored
// schedule has a Version greater than or equal to the given
// one; the upsert had no effect.
var ErrStaleVersion = storage.ErrStaleVersion

// ErrZoneConflict is returned by UpsertSchedule for a rule whose
// expression names a zone other than its Timezone: an RRULE
// DTSTART;TZID or a cron CRON_TZ. A zone given only in the
// expression becomes the rule's Timezone.
var ErrZoneConflict = rule.ErrZoneConflict

// ErrStartConflict is returned by UpsertSchedule for an RRULE
// whose DTSTART differs from the rule's StartAt: give one, or
// the same time in both.
var ErrStartConflict = rule.ErrStartConflict

type (
	// ScheduleQuery selects schedules for ListSchedules.
	ScheduleQuery = storage.ScheduleQuery

	// JobQuery selects the jobs of a schedule or a group for
	// ListJobs.
	JobQuery = storage.JobQuery

	// DeadLetter is a job that exhausted its retries.
	DeadLetter = storage.DeadLetter
)

const (
	MisfireSkip    = domain.MisfireSkip
	MisfireRunOnce = domain.MisfireRunOnce
	MisfireCatchUp = domain.MisfireCatchUp
)

const (
	BackoffFixed       = domain.BackoffFixed
	BackoffExponential = domain.BackoffExponential
)

const (
	ScheduleTypeCron     = domain.ScheduleCron
	ScheduleTypeRRule    = domain.ScheduleRRule
	ScheduleTypeInterval = domain.ScheduleInterval
	ScheduleTypeOnce     = domain.ScheduleOnce
)

// MetadataScheduledFor is the job metadata key holding the
// time a schedule-generated job was due.
const MetadataScheduledFor = domain.MetadataScheduledFor

// NewJob creates a new Job with the given identity, name,
// payload and metadata. If id is empty, an ULID is generated
// automatically when the job is submitted.
func NewJob(id, name string, data []byte, metadata map[string]string) Job {
	return domain.NewJob(id, name, data, metadata)
}

// NewJobSchedule creates a new recurring job schedule.
// If id is empty, the ID is generated automatically on Upsert.
func NewJobSchedule(id, name string, data []byte, rule ScheduleRule) JobSchedule {
	return domain.NewJobSchedule(id, name, data, rule)
}

// CronRule creates a cron-based recurrence rule.
func CronRule(expr string) ScheduleRule {
	return domain.NewCronScheduleRule(expr)
}

// RRuleRule creates an RFC 5545 RRULE recurrence rule.
func RRuleRule(expr string) ScheduleRule {
	return domain.NewRRuleScheduleRule(expr)
}

// OnceRule creates a rule that fires a single time at at.
func OnceRule(at time.Time) ScheduleRule {
	return domain.NewOnceScheduleRule(at)
}

// IntervalRule creates a fixed-interval recurrence rule.
func IntervalRule(d time.Duration) ScheduleRule {
	return domain.NewIntervalScheduleRule(d)
}

// ValidateRule checks that a rule is well formed and that its
// expression parses, so it can be rejected before it is stored.
func ValidateRule(r ScheduleRule) error {
	return rule.Validate(r)
}

// DefaultBackoff returns the default exponential backoff policy
// (100ms base, 10s max).
func DefaultBackoff() BackoffPolicy {
	return domain.DefaultBackoff()
}

// Worker is a function that processes a job.
type Worker = func(ctx context.Context, job *Job) error

// DirectWorker delivers the jobs of due schedule occurrences
// before they are stored (see Consumer.HandleDirect). It
// returns one error per job, or nil when all were delivered.
type DirectWorker = func(ctx context.Context, jobs []*Job) []error

type Processor interface {
	Handle(ctx context.Context, job *Job) error
}
