package bridge

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/zsweiter/hydra/contract"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/internal/parsers"

	"github.com/zsweiter/hydra/scheduling"
)

// build turns a create or replace into a schedule.
// target is where the item's occurrences are published.
func (it item) target() string {
	if it.def.Target != "" {
		return it.def.Target
	}

	return it.subject
}

func (b *Bridge) build(it item, trace, fp string) (*domain.JobSchedule, error) {
	d, msg := it.def, it.msg

	anchor := msg.Time
	if anchor.IsZero() {
		anchor = b.now()
	}
	jitter := jitterFor(it.key, d.Jitter)

	var rule domain.ScheduleRule
	switch d.Type {
	case contract.TypeOnce:
		at, err := onceAt(d.Rule, anchor)
		if err != nil {
			return nil, err
		}
		rule = domain.NewOnceScheduleRule(at)
	case contract.TypeInterval:
		every, err := contract.ParseDuration(d.Rule)
		if err != nil || every <= 0 {
			return nil, contract.NewAttrError(contract.AttrRule,
				fmt.Errorf("%w: interval %q must be a positive ISO 8601 duration", contract.ErrInvalid, d.Rule))
		}
		rule = domain.NewIntervalScheduleRule(every)
	case contract.TypeCron:
		rule = domain.NewCronScheduleRule(d.Rule)
	case contract.TypeRRule:
		rule = domain.NewRRuleScheduleRule(d.Rule)
	}

	if d.Type != contract.TypeOnce {
		// Anchoring to the message keeps RRULE and interval
		// occurrences aligned across restarts and redeliveries.
		start := anchor
		if d.Type == contract.TypeRRule {
			// RRULE has second precision (rrule-go truncates
			// DTSTART): a fractional anchor would put the
			// occurrence on it before the start bound.
			start = start.Truncate(time.Second)
		}
		if d.Start != nil {
			// Given: checked against the rule's DTSTART below.
			rule = rule.WithStartAt(*d.Start)
		}
		if d.End != nil {
			rule = rule.WithEndAt(*d.End)
		}

		if d.Timezone != "" {
			if err := checkZone(d.Timezone); err != nil {
				return nil, contract.NewAttrError(contract.AttrTimezone,
					fmt.Errorf("%w: %s: %v", contract.ErrInvalid, contract.AttrTimezone, err))
			}
		}

		// The zone can also come in the rule (an RRULE DTSTART,
		// a cron CRON_TZ): taken when it is the only one,
		// rejected when it differs.
		var err error
		if rule, err = scheduling.NormalizeZone(rule.WithTimezone(d.Timezone)); err != nil {
			attr := contract.AttrRule
			switch {
			case errors.Is(err, scheduling.ErrZoneConflict):
				attr = contract.AttrTimezone
			case errors.Is(err, scheduling.ErrStartConflict):
				attr = contract.AttrStart
			}
			return nil, contract.NewAttrError(attr, fmt.Errorf("%w: %v", contract.ErrInvalid, err))
		}

		if d.Start == nil {
			// The anchor is a bound, not a phase: an RRULE
			// DTSTART keeps the phase, and nothing before the
			// message fires.
			rule = rule.WithStartAt(start)
		}
		// Default to UTC rather than the host's zone, so every
		// instance computes the same occurrences.
		if rule.Timezone == "" {
			rule = rule.WithTimezone("UTC")
		}
	}
	rule = rule.WithOffset(d.Offset + jitter)
	if err := scheduling.Validate(rule); err != nil {
		return nil, contract.NewAttrError(contract.AttrRule, fmt.Errorf("%w: %v", contract.ErrInvalid, err))
	}

	target := it.target()

	// Stored headers are republished as they came, without the
	// recurrence: the definition's own attributes, the event's
	// and the application's. CloudEvents headers are lowercased,
	// and those every occurrence sets are left out, so
	// occurrences set them without looking for other spellings.
	headers := make(Header, len(msg.Header))
	for k, v := range msg.Header {
		if name, ok := b.binding.Attribute(k); ok {
			if strings.HasPrefix(name, contract.RecurrencePrefix) || b.occurrenceAttr(name) {
				continue
			}
			k = strings.ToLower(k)
		}
		headers[k] = append(headers[k], v...)
	}

	sch := domain.NewJobSchedule(it.key, target, msg.Data, rule)
	sch.Metadata = map[string]string{
		metaHeader:      encodeTemplate(headers),
		metaTarget:      target,
		metaID:          d.ID,
		metaOffset:      d.Offset.String(),
		metaJitter:      jitter.String(),
		metaTrace:       trace,
		metaFingerprint: fp,
	}

	if d.Group != "" {
		sch.Group = GroupKey(it.subject, d.Group)
		sch.Metadata[metaGroup] = d.Group
	}

	sch.MisfirePolicy = misfire(d.Misfire)
	sch.MaxJobs = d.Count
	sch.Priority = d.Priority
	sch.Version = msg.Version
	return &sch, nil
}

// checkZone checks a zone name received: an IANA zone, not
// "Local", the host's zone, which would differ between
// instances.
func checkZone(name string) error {
	if name == "Local" {
		return errors.New(`"Local" is the host's zone: name an IANA zone or UTC`)
	}
	_, err := parsers.LoadLocation(name)
	return err
}

// onceAt resolves the time of a once rule: an RFC 3339 time, an
// firstFrom is the time sch, built from it, looks for its
// first occurrence from. An RRULE anchored to its message (no
// recurrencestart) looks from just before the anchor, so an
// occurrence on the anchor itself, which COUNT counts, is not
// skipped because the message was processed a moment later.
// Zero for other rules: their first occurrence is the first
// after now.
func firstFrom(it item, sch *domain.JobSchedule) time.Time {
	if it.def.Type != contract.TypeRRule || it.def.Start != nil || sch.Rule.StartAt == nil {
		return time.Time{}
	}

	return sch.Rule.StartAt.Add(-time.Nanosecond)
}

// ISO 8601 delay from anchor, or anchor itself when empty.
func onceAt(rule string, anchor time.Time) (time.Time, error) {
	if rule == "" {
		return anchor, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, rule); err == nil {
		return t, nil
	}
	if delay, err := contract.ParseDuration(rule); err == nil {
		return anchor.Add(delay), nil
	}

	return time.Time{}, contract.NewAttrError(contract.AttrRule,
		fmt.Errorf("%w: once rule %q is neither an RFC 3339 time nor an ISO 8601 duration", contract.ErrInvalid, rule))
}

func misfire(policy string) domain.MisfirePolicy {
	switch policy {
	case contract.MisfireSkip:
		return domain.MisfireSkip
	case contract.MisfireCatchUp:
		return domain.MisfireCatchUp
	default:
		return domain.MisfireRunOnce
	}
}

// fingerprint identifies a definition as sent, so a repeat is
// recognised whatever event carries it: its recurrence
// attributes (but the action), what the event is (type,
// source, content type), where it goes and its data. Event ids,
// times and traces differ between retries and are left out.
func fingerprint(attrs map[string]string, target string, data []byte) string {
	names := make([]string, 0, len(attrs))
	for name := range attrs {
		if strings.HasPrefix(name, contract.RecurrencePrefix) && name != contract.AttrAction {
			names = append(names, name)
		}
	}
	slices.Sort(names)

	// One buffer, hashed with the data: the same bytes as
	// "name=value\x00"... "type\x00source\x00contenttype\x00target\x00" data.
	var stack [512]byte
	buf := stack[:0]
	for _, name := range names {
		buf = append(append(append(append(buf, name...), '='), attrs[name]...), 0)
	}
	for _, v := range [...]string{attrs[contract.AttrType], attrs[contract.AttrSource], attrs[contract.AttrDataContentType], target} {
		buf = append(append(buf, v...), 0)
	}

	h := sha256.New()
	h.Write(buf)
	h.Write(data)
	var sum [sha256.Size]byte
	return hex.EncodeToString(h.Sum(sum[:0])[:16])
}

// traceID picks who made a change: the trace of a W3C
// traceparent (version-traceid-spanid-flags), else the event id.
func traceID(attrs map[string]string) string {
	if parts := strings.Split(attrs[contract.AttrTraceParent], "-"); len(parts) == 4 && len(parts[1]) == 32 {
		return parts[1]
	}

	return attrs[contract.AttrID]
}

// jitterFor gives each schedule a fixed shift in [0, max),
// derived from its key, so it fires at the same point of the
// spread on every instance.
func jitterFor(key string, max time.Duration) time.Duration {
	steps := uint64(max / time.Millisecond) // stores keep milliseconds
	if steps == 0 {
		return 0
	}
	h := fnv.New64a()
	h.Write([]byte(key))
	return time.Duration(h.Sum64()%steps) * time.Millisecond
}

func clone(sch *domain.JobSchedule) *domain.JobSchedule {
	c := *sch
	c.Metadata = maps.Clone(sch.Metadata)
	if c.Metadata == nil {
		c.Metadata = map[string]string{}
	}
	return &c
}
