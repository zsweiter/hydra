package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/textproto"
	"strings"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nuid"
	"github.com/zsweiter/hydra/contract"
)

// Over NATS a change is published on the queue's definition
// subject, <prefix><queue>, as the definition the gateway would
// build from the same call (docs/CONTRACT.md), and the scheduler
// applies it in the order the stream stored it. The call returns
// once the stream stored it, so its Result is EffectAccepted: what
// it did, or why the scheduler refused it, is not known then.

// unsupported is the error of a call the broker cannot answer.
func unsupported(call string) error {
	return &Error{Code: "unsupported", Message: call + " reads the scheduler, which only the HTTP gateway serves; over NATS use hydra-scheduler's admin commands"}
}

func invalidErr(field string, err error) *Error {
	return &Error{Code: "invalid", Field: field, Message: err.Error()}
}

// contractErr converts an error of the contract.
func contractErr(err error) error {
	if ae, ok := errors.AsType[*contract.AttrError](err); ok {
		return invalidErr(ae.Attr, ae.Err)
	}
	return invalidErr("", err)
}

var accepted = Result{Effect: EffectAccepted}

// natsDefine publishes the definition d, carried by ev, of queue.
func (c *Scheduler) natsDefine(ctx context.Context, queue QueueName, d contract.Definition, ev contract.Event, data []byte) (Result, error) {
	if err := checkQueue(queue); err != nil {
		return Result{}, err
	}

	ev.ID = nuid.Next()
	if ev.Source == "" {
		ev.Source = c.source
	}
	if ev.Type == "" {
		ev.Type = queue
	}
	if t, ok := ctx.Value(traceKey{}).([2]string); ok {
		ev.TraceParent, ev.TraceState = t[0], t[1]
	}

	headers, err := contract.Headers(contract.NATS, ev, d)
	if err != nil {
		return Result{}, contractErr(err)
	}

	m := nats.NewMsg(c.prefix + queue)
	for k, v := range headers {
		m.Header.Set(k, v)
	}

	m.Data = data
	return accepted, c.natsPublish(ctx, m, ev.ID)
}

// natsPublish publishes m, deduplicated by the event id: a retry
// of the same event is dropped by the stream.
func (c *Scheduler) natsPublish(ctx context.Context, m *nats.Msg, id string) error {
	// The NATS client trims header values and turns CR and LF
	// into spaces: such a value would reach the scheduler changed
	// (another id, another group), so it is refused.
	for k, vs := range m.Header {
		for _, v := range vs {
			if v != textproto.TrimString(v) || strings.ContainsAny(v, "\r\n") {
				field, _ := contract.NATS.Attribute(k)
				return invalidErr(field, fmt.Errorf("%q cannot travel in a NATS header: no leading or trailing whitespace, CR or LF", v))
			}
		}
	}

	m.Header.Set(jetstream.MsgIDHeader, id)
	err := c.publish(ctx, m)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, jetstream.ErrNoStreamResponse), errors.Is(err, nats.ErrNoResponders):
		return &Error{Code: "invalid", Field: "queue", Message: fmt.Sprintf("no stream stores %s: the scheduler's streams must capture its definitions", m.Subject)}
	}

	return &Error{Code: "unavailable", Message: fmt.Sprintf("publish %s: %v", m.Subject, err)}
}

// checkQueue refuses a queue the gateway would: see checkSubject.
func checkQueue(queue QueueName) error {
	if err := checkSubject(queue); err != nil {
		return invalidErr("queue", err)
	}
	return nil
}

// checkSubject is the gateway's check of a queue or group in a
// route, so what goes over NATS would go over HTTP too: a literal
// subject, without wildcards, whitespace, control characters or
// empty tokens.
func checkSubject(s string) error {
	if s == "" {
		return errors.New("required")
	}
	if !pathSegment(s) {
		return fmt.Errorf("%q cannot be a path segment", s)
	}
	if strings.ContainsAny(s, "*>") {
		return fmt.Errorf("%q: wildcards are not allowed", s)
	}
	for _, r := range s {
		if r <= ' ' || r == 0x7f {
			return fmt.Errorf("%q: whitespace and control characters are not allowed", s)
		}
	}
	for tok := range strings.SplitSeq(s, ".") {
		if tok == "" {
			return fmt.Errorf("%q: empty token", s)
		}
	}
	return nil
}

func (c *Scheduler) natsUpsert(ctx context.Context, queue QueueName, s JobSchedule) (Result, error) {
	switch {
	case s.Name != "":
		return Result{}, invalidErr("name", errors.New("hydra-scheduler names a schedule by its id; the occurrences' subject is Target"))
	case len(s.Metadata) > 0:
		return Result{}, invalidErr("metadata", errors.New("only an embedded queue takes it"))
	}
	rule, err := s.Rule.wire()
	if err != nil {
		return Result{}, err
	}

	d := contract.Definition{
		Action: contract.ActionReplace, ID: s.ID, Group: s.Group,
		Type: rule.Type, Rule: rule.Expression, Timezone: rule.Timezone, Start: rule.Start, End: rule.End,
		Offset: s.Rule.Offset, Jitter: s.Jitter,
		Count: s.MaxJobs, Misfire: s.MisfirePolicy.String(), Priority: s.Priority, Target: s.Target,
	}
	// As the gateway reads the same schedule: JSON data is
	// application/json unless typed.
	contentType := s.ContentType
	if contentType == "" && len(s.Data) > 0 && json.Valid(s.Data) {
		contentType = "application/json"
	}
	return c.natsDefine(ctx, queue, d, contract.Event{Source: s.Source, Type: s.Type, ContentType: contentType}, s.Data)
}

func (c *Scheduler) natsChangeData(ctx context.Context, queue QueueName, id string, change DataChange) (Result, error) {
	if change.ApplyInstant {
		return Result{}, invalidErr("apply", errors.New("hydra-scheduler applies data to the occurrences not yet published"))
	}
	ev := contract.Event{}
	d := contract.Definition{ID: id}
	switch change.Op {
	case DataPut:
		d.Action, ev.ContentType = contract.ActionPut, change.ContentType
	case DataPatch:
		if !json.Valid(change.Data) {
			return Result{}, invalidErr("data", errors.New("a JSON Merge Patch (RFC 7386)"))
		}
		d.Action, ev.ContentType = contract.ActionPatch, "application/merge-patch+json"
	case DataRollback:
		d.Action, d.Revision = contract.ActionRollback, change.Revision
		change.Data = nil
	default:
		return Result{}, invalidErr("op", fmt.Errorf("data op %d: DataPut, DataPatch or DataRollback", change.Op))
	}
	return c.natsDefine(ctx, queue, d, ev, change.Data)
}

func (c *Scheduler) natsGroup(ctx context.Context, queue QueueName, group, action string) (Result, error) {
	if queue == "" {
		return Result{}, invalidErr("queue", errors.New("hydra-scheduler's groups are per queue; global groups are an embedded queue's, over HTTP"))
	}
	if err := checkSubject(group); err != nil {
		return Result{}, invalidErr("group", err)
	}

	return c.natsDefine(ctx, queue, contract.Definition{Action: action, Group: group}, contract.Event{}, nil)
}

// natsSend publishes a definition event as it is.
func (c *Scheduler) natsSend(ctx context.Context, queue QueueName, d Definition) (Result, error) {
	if err := d.check(); err != nil {
		return Result{}, err
	}
	if err := checkQueue(queue); err != nil {
		return Result{}, err
	}

	attrs := map[string]string{"specversion": contract.SpecVersion, "id": d.ID, "source": d.Source, "type": d.Type}
	for name, v := range d.Extensions {
		attrs[name] = v
	}
	if d.DataContentType != "" {
		attrs[contract.AttrDataContentType] = d.DataContentType
	}
	// Refused here as the scheduler would refuse it.
	if !hasRecurrence(attrs) {
		return Result{}, invalidErr("recurrence", errors.New("not a definition: no recurrence attributes"))
	}

	if _, err := contract.ParseDefinition(attrs); err != nil {
		return Result{}, contractErr(err)
	}

	m := nats.NewMsg(c.prefix + queue)
	for name, v := range attrs {
		m.Header.Set(contract.NATS.Header(name), v)
	}

	m.Data = d.Data
	return accepted, c.natsPublish(ctx, m, d.ID)
}

func hasRecurrence(attrs map[string]string) bool {
	for name := range attrs {
		if strings.HasPrefix(name, contract.RecurrencePrefix) {
			return true
		}
	}
	return false
}
