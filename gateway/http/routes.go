package httpgateway

import (
	"errors"
	"fmt"
	"mime"
	"net/http"
	"strings"
	"time"
)

// Permission subjects. A request is allowed when its identity
// may publish on the subject of what it does, as a NATS user
// publishing there would be:
//
//   - changing the schedules or groups of a queue, or ingesting
//     events for it: the queue's definition subject, by default
//     "schedule.<queue>", where a producer publishes them;
//   - reading them: "$HYDRA.INFO.<queue>";
//   - submitting, deleting and listing jobs: "$HYDRA.JOB.<queue>";
//   - dead letters: "$HYDRA.DLQ.<queue>";
//   - an embedded queue's groups, global: "$HYDRA.GROUP.<group>"
//     to change them, "$HYDRA.GROUPINFO.<group>" to read them.
const (
	SubjectInfo      = "$HYDRA.INFO."
	SubjectJob       = "$HYDRA.JOB."
	SubjectDLQ       = "$HYDRA.DLQ."
	SubjectGroup     = "$HYDRA.GROUP."
	SubjectGroupInfo = "$HYDRA.GROUPINFO."
)

// Capability names, as GET /v1/capabilities lists them.
const (
	CapSchedules    = "schedules"
	CapScheduleData = "schedule_data"
	CapGroups       = "groups"
	CapJobs         = "jobs"
	CapDeadLetters  = "dead_letters"
	CapEvents       = "events"
)

func (g *Gateway) routes() {
	g.handle("GET /v1/capabilities", func(c *call) error {
		writeJSON(c.w, http.StatusOK, map[string]any{"capabilities": g.caps})
		return nil
	})

	if s, ok := g.backend.(Schedules); ok {
		g.caps = append(g.caps, CapSchedules)
		g.scheduleRoutes(s)
	}
	if d, ok := g.backend.(ScheduleData); ok {
		g.caps = append(g.caps, CapScheduleData)
		g.dataRoutes(d)
	}
	if gr, ok := g.backend.(Groups); ok {
		g.caps = append(g.caps, CapGroups)
		g.groupRoutes(gr)
	}
	if j, ok := g.backend.(Jobs); ok {
		g.caps = append(g.caps, CapJobs)
		g.jobRoutes(j)
	}
	if d, ok := g.backend.(DeadLetters); ok {
		g.caps = append(g.caps, CapDeadLetters)
		g.deadLetterRoutes(d)
	}
	if e, ok := g.backend.(Events); ok {
		g.caps = append(g.caps, CapEvents)
		g.eventRoutes(e)
	}
}

// defSubject is the subject whose publish permission allows
// changing queue's schedules.
func (g *Gateway) defSubject(queue string) string {
	if e, ok := g.backend.(Events); ok {
		return e.DefinitionSubject(queue)
	}

	return g.defPrefix + queue
}

// queueOf returns the queue a request names, validated: a
// subject a broker could carry, without wildcards.
func queueOf(c *call) (string, error) {
	q := c.r.PathValue("queue")
	if err := checkSubject(q); err != nil {
		return "", invalid("queue", err)
	}

	return q, nil
}

// checkSubject requires s to be a literal subject: tokens
// separated by dots, none empty, without wildcards, whitespace
// or control characters. Permissions match on such subjects.
func checkSubject(s string) error {
	if s == "" {
		return errors.New("required")
	}
	if strings.ContainsAny(s, "*>") {
		return fmt.Errorf("%q: wildcards are not allowed", s)
	}

	for _, r := range s {
		if r <= ' ' || r == 0x7f {
			return fmt.Errorf("%q: whitespace and control characters are not allowed", s)
		}
	}

	for _, tok := range strings.Split(s, ".") {
		if tok == "" {
			return fmt.Errorf("%q: empty token", s)
		}
	}

	return nil
}

// groupOf returns the group a request names.
func groupOf(c *call) (string, error) {
	gr := c.r.PathValue("group")
	if err := checkSubject(gr); err != nil {
		return "", invalid("group", err)
	}

	return gr, nil
}

func pathID(c *call, name string) (string, error) {
	id := c.r.PathValue(name)
	if strings.TrimSpace(id) == "" {
		return "", invalid(name, errors.New("required"))
	}

	return id, nil
}

func (g *Gateway) scheduleRoutes(s Schedules) {
	const one = "/v1/queues/{queue}/schedules/{id}"

	g.handle("PUT "+one, func(c *call) error {
		queue, id, err := g.scheduleTarget(c)
		if err != nil {
			return err
		}

		var spec ScheduleSpec
		if err := c.decode(&spec); err != nil {
			return err
		}

		o, err := s.UpsertSchedule(c.r.Context(), queue, id, spec, c.request())
		if err != nil {
			return err
		}

		return c.outcome(o)
	})

	g.handle("POST "+one+"/{action}", func(c *call) error {
		action := c.r.PathValue("action")
		if action != ActionPause && action != ActionResume && action != ActionCancel {
			return fmt.Errorf("%w: %s", ErrNotFound, c.r.URL.Path)
		}

		queue, id, err := g.scheduleTarget(c)
		if err != nil {
			return err
		}

		o, err := s.ChangeSchedule(c.r.Context(), queue, id, action, c.request())
		if err != nil {
			return err
		}

		return c.outcome(o)
	})

	g.handle("DELETE "+one, func(c *call) error {
		queue, id, err := g.scheduleTarget(c)
		if err != nil {
			return err
		}

		o, err := s.ChangeSchedule(c.r.Context(), queue, id, ActionDelete, c.request())
		if err != nil {
			return err
		}

		return c.outcome(o)
	})

	g.handle("GET "+one, func(c *call) error {
		queue, err := queueOf(c)
		if err != nil {
			return err
		}

		id, err := pathID(c, "id")
		if err != nil {
			return err
		}

		if err := c.allow(SubjectInfo + queue); err != nil {
			return err
		}

		sch, err := s.GetSchedule(c.r.Context(), queue, id)
		if err != nil {
			return err
		}

		writeJSON(c.w, http.StatusOK, sch)
		return nil
	})

	g.handle("GET /v1/queues/{queue}/schedules", func(c *call) error {
		queue, err := queueOf(c)
		if err != nil {
			return err
		}

		if err := c.allow(SubjectInfo + queue); err != nil {
			return err
		}

		q, err := c.listQuery()
		if err != nil {
			return err
		}

		page, err := s.ListSchedules(c.r.Context(), queue, q)
		if err != nil {
			return err
		}

		if page.Items == nil {
			page.Items = []Schedule{}
		}

		writeJSON(c.w, http.StatusOK, page)
		return nil
	})
}

// scheduleTarget returns the queue and id of a write to a
// schedule, once allowed.
func (g *Gateway) scheduleTarget(c *call) (string, string, error) {
	queue, err := queueOf(c)
	if err != nil {
		return "", "", err
	}

	id, err := pathID(c, "id")
	if err != nil {
		return "", "", err
	}

	if err := c.allow(g.defSubject(queue)); err != nil {
		return "", "", err
	}

	return queue, id, nil
}

func (g *Gateway) dataRoutes(d ScheduleData) {
	const data = "/v1/queues/{queue}/schedules/{id}/data"

	change := func(c *call, spec DataSpec) error {
		queue, id, err := g.scheduleTarget(c)
		if err != nil {
			return err
		}
		spec.Instant = c.r.URL.Query().Get("apply") == "instant"
		o, err := d.ChangeData(c.r.Context(), queue, id, spec, c.request())
		if err != nil {
			return err
		}
		return c.outcome(o)
	}

	// The body is the new data, byte for byte, of the type its
	// Content-Type says.
	g.handle("PUT "+data, func(c *call) error {
		return change(c, DataSpec{Op: DataPut, Data: c.body, ContentType: c.r.Header.Get("Content-Type")})
	})

	// The body is a JSON Merge Patch (RFC 7386) of the data.
	g.handle("PATCH "+data, func(c *call) error {
		if mt, _, _ := mime.ParseMediaType(c.r.Header.Get("Content-Type")); mt != "application/merge-patch+json" && mt != "application/json" {
			return invalid("content-type", errors.New("a patch is application/merge-patch+json"))
		}

		return change(c, DataSpec{Op: DataPatch, Data: c.body})
	})

	g.handle("POST /v1/queues/{queue}/schedules/{id}/rollback", func(c *call) error {
		var body struct {
			Revision int `json:"revision"`
		}

		if len(c.body) > 0 {
			if err := c.decode(&body); err != nil {
				return err
			}
		}

		if body.Revision < 0 {
			return invalid("revision", errors.New("must be positive"))
		}

		return change(c, DataSpec{Op: DataRollback, Revision: body.Revision})
	})
}

func (g *Gateway) groupRoutes(gr Groups) {
	base := "/v1/groups/{group}"
	if gr.GroupsPerQueue() {
		base = "/v1/queues/{queue}/groups/{group}"
	}

	// target returns the queue ("" when groups are global) and
	// the group of a request, once allowed to write or read.
	target := func(c *call, write bool) (string, string, error) {
		group, err := groupOf(c)
		if err != nil {
			return "", "", err
		}
		if !gr.GroupsPerQueue() {
			subject := SubjectGroupInfo + group
			if write {
				subject = SubjectGroup + group
			}
			return "", group, c.allow(subject)
		}

		queue, err := queueOf(c)
		if err != nil {
			return "", "", err
		}

		subject := SubjectInfo + queue
		if write {
			subject = g.defSubject(queue)
		}

		return queue, group, c.allow(subject)
	}

	change := func(c *call, action string) error {
		queue, group, err := target(c, true)
		if err != nil {
			return err
		}

		o, err := gr.ChangeGroup(c.r.Context(), queue, group, action, c.request())
		if err != nil {
			return err
		}
		return c.outcome(o)
	}

	g.handle("POST "+base+"/{action}", func(c *call) error {
		action := c.r.PathValue("action")
		if action != ActionPause && action != ActionResume && action != ActionCancel {
			return fmt.Errorf("%w: %s", ErrNotFound, c.r.URL.Path)
		}

		return change(c, action)
	})
	g.handle("DELETE "+base, func(c *call) error {
		return change(c, ActionDelete)
	})

	g.handle("GET "+base, func(c *call) error {
		queue, group, err := target(c, false)
		if err != nil {
			return err
		}

		stats, err := gr.GroupStats(c.r.Context(), queue, group)
		if err != nil {
			return err
		}

		writeJSON(c.w, http.StatusOK, stats)
		return nil
	})

	g.handle("GET "+base+"/members", func(c *call) error {
		queue, group, err := target(c, false)
		if err != nil {
			return err
		}

		q, err := c.listQuery()
		if err != nil {
			return err
		}

		page, err := gr.GroupMembers(c.r.Context(), queue, group, q)
		if err != nil {
			return err
		}

		if page.Items == nil {
			page.Items = []string{}
		}

		writeJSON(c.w, http.StatusOK, page)
		return nil
	})
}

func (g *Gateway) jobRoutes(j Jobs) {
	target := func(c *call) (string, error) {
		queue, err := queueOf(c)
		if err != nil {
			return "", err
		}

		return queue, c.allow(SubjectJob + queue)
	}

	g.handle("POST /v1/queues/{queue}/jobs", func(c *call) error {
		queue, err := target(c)
		if err != nil {
			return err
		}

		var spec JobSpec
		if err := c.decode(&spec); err != nil {
			return err
		}

		if spec.IdempotencyKey == "" {
			spec.IdempotencyKey = c.r.Header.Get("Idempotency-Key")
		}

		job, err := j.SubmitJob(c.r.Context(), queue, spec)
		if err != nil {
			return err
		}

		writeJSON(c.w, http.StatusCreated, job)
		return nil
	})

	g.handle("DELETE /v1/queues/{queue}/jobs/{id}", func(c *call) error {
		queue, err := target(c)
		if err != nil {
			return err
		}

		id, err := pathID(c, "id")
		if err != nil {
			return err
		}

		if err := j.RemoveJob(c.r.Context(), queue, id); err != nil {
			return err
		}

		c.w.WriteHeader(http.StatusNoContent)
		return nil
	})

	g.handle("GET /v1/queues/{queue}/jobs", func(c *call) error {
		queue, err := target(c)
		if err != nil {
			return err
		}

		v := c.r.URL.Query()
		q := JobQuery{Schedule: v.Get("schedule"), Group: v.Get("group"), Statuses: v["status"]}
		if q.Schedule == "" && q.Group == "" {
			return invalid("schedule", errors.New("schedule or group is required"))
		}

		if b := v.Get("before"); b != "" {
			t, err := time.Parse(time.RFC3339Nano, b)
			if err != nil {
				return invalid("before", err)
			}
			q.Before = t
		}

		if q.Limit, err = limitOf(v.Get("limit")); err != nil {
			return err
		}

		jobs, err := j.ListJobs(c.r.Context(), queue, q)
		if err != nil {
			return err
		}

		if jobs == nil {
			jobs = []Job{}
		}

		writeJSON(c.w, http.StatusOK, map[string]any{"items": jobs})
		return nil
	})
}

func (g *Gateway) deadLetterRoutes(d DeadLetters) {
	target := func(c *call) (string, error) {
		queue, err := queueOf(c)
		if err != nil {
			return "", err
		}

		return queue, c.allow(SubjectDLQ + queue)
	}

	g.handle("GET /v1/queues/{queue}/dead-letters", func(c *call) error {
		queue, err := target(c)
		if err != nil {
			return err
		}

		items, err := d.ListDeadLetters(c.r.Context(), queue)
		if err != nil {
			return err
		}

		if items == nil {
			items = []DeadLetter{}
		}

		writeJSON(c.w, http.StatusOK, map[string]any{"items": items})
		return nil
	})

	g.handle("POST /v1/queues/{queue}/dead-letters/{id}/requeue", func(c *call) error {
		queue, err := target(c)
		if err != nil {
			return err
		}

		id, err := pathID(c, "id")
		if err != nil {
			return err
		}

		if err := d.RequeueDeadLetter(c.r.Context(), queue, id); err != nil {
			return err
		}

		c.w.WriteHeader(http.StatusNoContent)
		return nil
	})
}
