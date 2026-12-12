package redis

import (
	"strconv"

	"github.com/zsweiter/hydra/domain"
)

// DefaultPrefix is the key prefix used unless WithPrefix sets
// another.
const DefaultPrefix = "hydra"

// keys builds the key names of one prefix. The fixed ones,
// the due index of every shard and the status indexes are
// built once, not on every call.
type keys struct {
	p string

	dlqIndexKey, scheduledKey, activeKey, changedKey, completedKey string
	instancesKey, pausedKey, leasesKey, queuesKey                  string

	dueKeys    [domain.ShardCount]string
	statusKeys [int(domain.ScheduleArchived) + 1]string
}

func newKeys(prefix string) *keys {
	p := "{" + prefix + "}:"
	k := &keys{
		p:            p,
		dlqIndexKey:  p + "dlq:index",
		scheduledKey: p + "scheduled",
		activeKey:    p + "schedules:active",
		changedKey:   p + "schedules:changed",
		completedKey: p + "jobs:completed",
		instancesKey: p + "instances",
		pausedKey:    p + "queues:paused",
		leasesKey:    p + "leases",
		queuesKey:    p + "queues",
	}
	for i := range k.dueKeys {
		k.dueKeys[i] = p + "schedules:due:" + strconv.Itoa(i)
	}
	for i := range k.statusKeys {
		k.statusKeys[i] = p + "schedules:status:" + strconv.Itoa(i)
	}
	return k
}

func (k *keys) job(id string) string          { return k.p + "job:" + id }
func (k *keys) ready(q string) string         { return k.p + "q:" + q + ":ready" }
func (k *keys) schedule(id string) string     { return k.p + "schedule:" + id }
func (k *keys) dlq(id string) string          { return k.p + "dlq:" + id }
func (k *keys) scheduleJobs(id string) string { return k.p + "schedule:" + id + ":jobs" }
func (k *keys) due(shard int) string          { return k.dueKeys[shard] }

// groupSchedules holds the schedule IDs of a group, all scored
// 0 so they page by ID with ZRANGEBYLEX. Ungrouped schedules
// have none.
func (k *keys) groupSchedules(group string) string { return k.p + "groups:schedules:" + group }

// groupJobs holds the job IDs of a group, scored by creation
// time like a schedule's jobs index.
func (k *keys) groupJobs(group string) string { return k.p + "groups:jobs:" + group }
func (k *keys) status(s domain.ScheduleStatus) string {
	if int(s) < len(k.statusKeys) {
		return k.statusKeys[s]
	}
	return k.p + "schedules:status:" + strconv.Itoa(int(s))
}

func (k *keys) dlqIndex() string        { return k.dlqIndexKey }
func (k *keys) scheduled() string       { return k.scheduledKey }
func (k *keys) activeSchedules() string { return k.activeKey }
func (k *keys) changed() string         { return k.changedKey }
func (k *keys) completed() string       { return k.completedKey }
func (k *keys) instances() string       { return k.instancesKey }
func (k *keys) pausedQueues() string    { return k.pausedKey }

// leases holds leased job IDs scored by lease expiry, so
// expired leases are found with a range query instead of a
// keyspace scan, and can be extended in place.
func (k *keys) leases() string { return k.leasesKey }

// queues holds every queue name that received a job, so
// listing queues does not scan the keyspace.
func (k *keys) queues() string { return k.queuesKey }

var historyStatuses = []domain.ScheduleStatus{domain.ScheduleFinished, domain.ScheduleCancelled, domain.ScheduleArchived}
