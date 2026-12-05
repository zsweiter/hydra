package scheduler

import (
	"context"

	"github.com/zsweiter/hydra/domain"

	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage"
)

// EventType describes what kind of schedule change occurred.
type EventType int

const (
	EventScheduleAdded EventType = iota
	EventScheduleRemoved
	EventSchedulePaused
	EventScheduleResumed
)

// Event carries a schedule change notification to the Scheduler.
type Event struct {
	Type       EventType
	ScheduleID string

	// Schedule, when set, is the schedule as just saved: the
	// scheduler builds its entry from it instead of loading it
	// back from storage. Only its timing fields are kept (see
	// Notify); the occurrence is checked against storage when it
	// fires, so a snapshot overtaken by another change is
	// corrected then.
	Schedule *domain.JobSchedule
}

// EventFor returns the event for a schedule just saved, by its
// status, carrying it as a snapshot.
func EventFor(sch *domain.JobSchedule) Event {
	event := Event{Type: EventScheduleAdded, ScheduleID: sch.ID, Schedule: sch}
	switch sch.Status {
	case domain.SchedulePaused:
		event.Type = EventSchedulePaused
	case domain.ScheduleFinished, domain.ScheduleCancelled, domain.ScheduleArchived:
		event.Type = EventScheduleRemoved
	}
	return event
}

// eventLoadChunk caps the IDs of one load when events carry no
// snapshot.
const eventLoadChunk = 1000

// Notify queues a schedule event for the Scheduler and wakes
// it up. It never blocks and never drops events.
func (s *Scheduler) Notify(event Event) {
	if event.Schedule != nil {
		// A copy, without the payload: the caller may change or
		// reuse its schedule once Notify returns.
		snap := *event.Schedule
		snap.Data, snap.Metadata = nil, nil
		event.Schedule = &snap
	}

	s.eventsMu.Lock()
	s.events = append(s.events, event)
	s.eventsMu.Unlock()
	s.Signal()
}

func (s *Scheduler) drainEvents(ctx context.Context) {
	s.eventsMu.Lock()
	events := s.events
	s.events = nil
	s.eventsMu.Unlock()

	if len(events) == 0 {
		return
	}

	// Only the last event of each schedule matters; the rest
	// are applied in order.
	last := make(map[string]int, len(events))
	for i, e := range events {
		last[e.ScheduleID] = i
	}
	var load []string
	for i, e := range events {
		if last[e.ScheduleID] != i {
			continue
		}
		// Saved by this instance: its cached payload is stale.
		s.payloads.drop(e.ScheduleID)
		switch e.Type {
		case EventScheduleRemoved, EventSchedulePaused:
			s.forget(e.ScheduleID)
		default:
			if e.Schedule != nil {
				s.adopt(e.Schedule)
			} else {
				load = append(load, e.ScheduleID)
			}
		}
	}

	for len(load) > 0 {
		n := min(len(load), eventLoadChunk)
		s.loadEntries(ctx, load[:n])
		load = load[n:]
	}
}

// follow reloads schedules whose claim was lost and puts them
// back at their persisted state.
func (s *Scheduler) follow(ctx context.Context, ids []string) {
	schedules, err := s.storage.LoadSchedules(ctx, ids)
	if err != nil {
		s.storeError("load lost claims", err, logger.Fields{"schedules": len(ids)})
		return
	}

	found := make(map[string]bool, len(schedules))
	for _, sch := range schedules {
		found[sch.ID] = true
		s.adopt(sch)
	}

	for _, id := range ids {
		if !found[id] {
			s.forget(id)
		}
	}
}

// loadEntries rebuilds the entries of schedules from storage,
// in one round trip, without their payload when the store
// can leave it out.
func (s *Scheduler) loadEntries(ctx context.Context, ids []string) {
	var schedules []*domain.JobSchedule
	var err error
	if light, ok := s.storage.(storage.LightScheduleLoader); ok {
		schedules, err = light.LoadSchedulesLight(ctx, ids)
	} else {
		schedules, err = s.storage.LoadSchedules(ctx, ids)
	}

	if err != nil {
		// The window's next load or sync picks them up.
		s.storeError("load changed schedules", err, logger.Fields{"schedules": len(ids)})
		for _, id := range ids {
			s.forget(id)
		}
		return
	}

	found := make(map[string]bool, len(schedules))
	for _, sch := range schedules {
		found[sch.ID] = true
		s.adopt(sch)
	}

	for _, id := range ids {
		if !found[id] {
			s.forget(id)
		}
	}
}

// adopt puts a schedule in the window at its persisted state,
// or drops it if it is no longer active. A schedule outside
// the window is left to a later load. It is inserted even from
// a shard owned elsewhere, so a new schedule fires without
// waiting for its owner to load it; the claim keeps the
// occurrence unique and the owner takes over after it.
func (s *Scheduler) adopt(sch *domain.JobSchedule) {
	if sch.Status != domain.ScheduleActive {
		s.forget(sch.ID)
		return
	}
	if sch.NextRunAt != nil && sch.NextRunAt.After(s.horizon) {
		// Outside the window: not worth compiling now, the
		// window's load brings it when it is due.
		s.forget(sch.ID)
		return
	}

	s.mu.Lock()
	old := s.entries[sch.ID]
	s.mu.Unlock()

	entry := s.entryFor(sch, old)
	if entry == nil || entry.NextRunNanos > s.horizon.UnixNano() {
		s.forget(sch.ID)
		return
	}
	s.push(entry, false)
}
