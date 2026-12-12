package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

const adminUsage = `usage:
  hydra-scheduler                          run the scheduler
  hydra-scheduler version                  print the version
  hydra-scheduler probe -live | -ready | -healthy [addr]
                                           probe a scheduler on ADMIN_ADDR (or addr):
                                           -live     the process answers
                                           -ready    NATS, streams and store are up
                                           -healthy  ready, and occurrences go out
                                           exit 0 if it passes, 1 with the reason
  hydra-scheduler schedules [--status s] [--group subject group] [--limit n] [--offset n]
                                           list schedules; s is active, paused,
                                           finished, cancelled or archived (repeatable)
  hydra-scheduler group <subject> <group> [--status s] [--limit n]
                                           count a group's schedules by status,
                                           then list its members in id order
  hydra-scheduler schedule <subject> <recurrenceid>
  hydra-scheduler schedule <schedule-id>   show a schedule, then its archived
                                           revisions, newest first

Admin commands read the same STORE as the scheduler and
print one JSON object per line. They only read: schedules are
created, replaced, paused, resumed, cancelled and deleted by
publishing to a stream (recurrenceaction), so every change is
ordered and traced.`

// admin runs an inspection command against the store. It does
// not start the scheduler, so it can run beside a live one.
func admin(ctx context.Context, args []string, out io.Writer) (err error) {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}

	store, err := openStore(cfg.store)
	if err != nil {
		return err
	}

	defer func() { err = errors.Join(err, store.Close()) }()
	enc := json.NewEncoder(out)

	switch args[0] {
	case "schedules":
		return adminSchedules(ctx, store, args[1:], enc)
	case "schedule":
		return adminSchedule(ctx, store, args[1:], enc)
	case "group":
		return adminGroup(ctx, store, args[1:], enc)
	default:
		return fmt.Errorf("unknown command %q\n\n%s", args[0], adminUsage)
	}
}

type statusList []domain.ScheduleStatus

// String prints the names, [active paused]. ScheduleStatus is a
// uint8, so the slice is not converted to a string.
func (s *statusList) String() string {
	names := make([]string, len(*s))
	for i, st := range *s {
		names[i] = st.String()
	}

	return fmt.Sprint(names)
}

func (s *statusList) Set(v string) error {
	for _, st := range []domain.ScheduleStatus{domain.ScheduleActive, domain.SchedulePaused, domain.ScheduleFinished, domain.ScheduleCancelled, domain.ScheduleArchived} {
		if st.String() == v {
			*s = append(*s, st)
			return nil
		}
	}

	return fmt.Errorf("unknown status %q", v)
}

func adminSchedules(ctx context.Context, store storage.ScheduleStore, args []string, enc *json.Encoder) error {
	fs := flag.NewFlagSet("schedules", flag.ContinueOnError)
	var statuses statusList
	fs.Var(&statuses, "status", "filter by status")
	limit := fs.Int("limit", 100, "page size")
	offset := fs.Int("offset", 0, "page offset")
	groupSubject := fs.String("group", "", "subject of the group, followed by the group's name")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var group string
	if *groupSubject != "" {
		// --group <subject> <group>: the name is the next
		// argument, then the other flags.
		rest := fs.Args()
		if len(rest) == 0 {
			return errors.New("--group takes a subject and a group: --group <subject> <group>")
		}
		group = bridge.GroupKey(*groupSubject, rest[0])
		if err := fs.Parse(rest[1:]); err != nil {
			return err
		}
	}

	schedules, err := store.ListSchedules(ctx, storage.ScheduleQuery{
		Statuses: statuses,
		Group:    group,
		Limit:    *limit,
		Offset:   *offset,
	})
	if err != nil {
		return err
	}

	for _, s := range schedules {
		if err := enc.Encode(scheduleView(s)); err != nil {
			return err
		}
	}
	return nil
}

func scheduleView(s *domain.JobSchedule) map[string]any {
	rule := s.Rule.String()
	if s.Rule.Type == domain.ScheduleInterval {
		rule = contract.FormatDuration(time.Duration(s.Rule.IntervalNanos))
	}
	view := map[string]any{
		"id":          s.ID,
		"target":      s.Name,
		"group":       bridge.GroupName(s),
		"status":      s.Status.String(),
		"revision":    bridge.Revision(s),
		"trace_id":    bridge.TraceID(s),
		"rule_type":   s.Rule.Type,
		"rule":        rule,
		"offset":      contract.FormatDuration(s.Rule.Offset),
		"occurrences": s.GeneratedJobs,
		"count":       s.MaxJobs,
		"next_run_at": s.NextRunAt,
		"last_run_at": s.LastRunAt,
		"version":     s.Version,
		"created_at":  s.CreatedAt,
		"updated_at":  s.UpdatedAt,
	}

	if view["group"] == "" {
		delete(view, "group")
	}

	if prev := bridge.PreviousRevision(s); prev != "" {
		view["previous"] = prev
	}
	for k, v := range bridge.Lifecycle(s) {
		view[k] = v
	}

	if action, restored := bridge.DataChange(s); action != "" {
		// The revision changed only the data.
		view["data_action"] = action
		if restored > 0 {
			view["restored"] = restored
		}
	}

	return view
}

// adminSchedule prints a schedule and walks back its archived
// revisions.
func adminSchedule(ctx context.Context, store storage.ScheduleStore, args []string, enc *json.Encoder) error {
	var id string
	switch len(args) {
	case 1:
		id = args[0]
	case 2:
		id = bridge.ScheduleKey(args[0], args[1])
	default:
		return fmt.Errorf("schedule takes an id, or a subject and a name\n\n%s", adminUsage)
	}

	for first := true; id != ""; first = false {
		s, err := store.LoadSchedule(ctx, id)
		if err != nil && !first {
			// Archived revisions older than HISTORY_TTL
			// are purged.
			return enc.Encode(map[string]any{"id": id, "purged": true})
		}
		if err != nil {
			return err
		}
		if err := enc.Encode(scheduleView(s)); err != nil {
			return err
		}
		id = bridge.PreviousRevision(s)
	}
	return nil
}

// adminGroup prints the counts of a group's schedules by status,
// then its members, in id order.
func adminGroup(ctx context.Context, store storage.ScheduleStore, args []string, enc *json.Encoder) error {
	if len(args) < 2 {
		return fmt.Errorf("group takes a subject and a name\n\n%s", adminUsage)
	}

	subject, name := args[0], args[1]
	fs := flag.NewFlagSet("group", flag.ContinueOnError)
	var statuses statusList
	fs.Var(&statuses, "status", "filter the members by status")
	limit := fs.Int("limit", 100, "members listed at most")
	if err := fs.Parse(args[2:]); err != nil {
		return err
	}

	key := bridge.GroupKey(subject, name)
	counts, err := store.GroupScheduleCounts(ctx, key)
	if err != nil {
		return err
	}

	byName := make(map[string]int64, len(counts))
	var total int64
	for st, n := range counts {
		byName[st.String()] = n
		total += n
	}

	if err := enc.Encode(map[string]any{"subject": subject, "group": name, "schedules": total, "by_status": byName}); err != nil {
		return err
	}

	ids, err := store.GroupMembers(ctx, storage.MemberQuery{Group: key, Statuses: statuses, Limit: *limit})
	if err != nil {
		return err
	}

	members, err := store.LoadSchedules(ctx, ids)
	if err != nil {
		return err
	}

	slices.SortFunc(members, func(a, b *domain.JobSchedule) int { return strings.Compare(a.ID, b.ID) })
	for _, s := range members {
		if err := enc.Encode(scheduleView(s)); err != nil {
			return err
		}
	}

	return nil
}
