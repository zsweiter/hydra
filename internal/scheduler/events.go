package scheduler

import (
	"context"

	"sync/atomic"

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

// eventNode is one queued event: the queue is a singly linked
// list behind an atomic pointer, pushed at the head.
type eventNode struct {
	ev   Event
	next *eventNode
}

// eventQueue is a lock-free multi-producer, single-consumer
// queue of events. Producers (any goroutine calling Notify)
// CAS their node at the head; the single consumer (Run's
// drainEvents) takes all of them with one atomic swap, oldest
// first: pushes land at the head, so the take reverses the
// walk and the publish order survives.
//
// One small node per event instead of a shared slice: no
// lock on the hot path, no copies of the queue under a burst
// of notifies, and taken nodes are garbage the moment they
// are read.
//
// Order: each producer's events come out in its push order;
// across producers the take order is whichever CAS won, which
// is fine: consumers only order events of one schedule, and
// one schedule's changes are notified from one goroutine.
type eventQueue struct {
	head atomic.Pointer[eventNode]
}

// push queues an event. It never blocks and never drops.
func (q *eventQueue) push(ev Event) {
	n := &eventNode{ev: ev}
	for {
		n.next = q.head.Load()
		if q.head.CompareAndSwap(n.next, n) {
			return
		}
	}
}

// takeAll takes every queued event, oldest first. The popped
// list belongs to the caller: further pushes start a fresh
// list.
func (q *eventQueue) takeAll() []Event {
	head := q.head.Swap(nil)
	if head == nil {
		return nil
	}

	n := 0
	for node := head; node != nil; node = node.next {
		n++
	}

	events := make([]Event, n)
	for i := n - 1; head != nil; i-- {
		events[i] = head.ev
		head = head.next
	}

	return events
}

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

	s.events.push(event)
	s.Signal()
}

func (s *Scheduler) drainEvents(ctx context.Context) {
	events := s.events.takeAll()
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
//
// A window already at its limit (SetWindow) takes no new
// schedule: it is left to the window's next load, which reloads
// within the limit. Changes of a schedule already held go in.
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
	full := old == nil && s.windowLimit > 0 && len(s.entries) >= s.windowLimit
	s.mu.Unlock()
	if full {
		s.forget(sch.ID)
		return
	}

	entry := s.entryFor(sch, old)
	if entry == nil || entry.NextRunNanos > s.horizon.UnixNano() {
		s.forget(sch.ID)
		return
	}

	s.push(entry, false)
}
