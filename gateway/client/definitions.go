package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// MaxDefinitions is the most definitions one SendDefinitions
// carries.
const MaxDefinitions = 1000

// Definition is a schedule's definition as a CloudEvent, the way
// a producer publishes it on schedule.<queue> (see
// docs/CONTRACT.md): the recurrence attributes go in Extensions
// (recurrenceid, recurrencetype, recurrencerule,
// recurrenceaction...). For hydra-scheduler only.
type Definition struct {
	ID     string // required
	Source string // required
	Type   string // required

	// Extensions are the other attributes, by name, lower case.
	Extensions map[string]string

	DataContentType string
	Data            []byte
}

// DefinitionResult is the result of one definition of
// SendDefinitions: what it did, or the error that rejected it.
type DefinitionResult struct {
	Result
	Err error // an *Error
}

func (d Definition) check() error {
	if d.ID == "" || d.Source == "" || d.Type == "" {
		return invalidErr("id", errors.New("a definition needs ID, Source and Type"))
	}

	if err := checkContentType("datacontenttype", d.DataContentType); err != nil {
		return err
	}

	for name := range d.Extensions {
		switch name {
		case "specversion", "id", "source", "type", "datacontenttype", "data", "data_base64":
			return invalidErr(name, fmt.Errorf("extension %q: not an extension", name))
		}
		if !attributeName(name) {
			return invalidErr(name, fmt.Errorf("extension %q: CloudEvents attribute names are a-z and 0-9", name))
		}
	}

	return nil
}

// attributeName reports a CloudEvents attribute name: lower-case
// ASCII letters and digits.
func attributeName(name string) bool {
	if name == "" {
		return false
	}

	for i := 0; i < len(name); i++ {
		if c := name[i]; (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return false
		}
	}

	return true
}

func eventsPath(queue QueueName) []string { return []string{"v1", "queues", queue, "events"} }

// SendDefinition sends a definition as a CloudEvent in binary
// mode. Over NATS it is published as it is, its id as the
// stream's deduplication id, after the checks the contract makes
// without parsing the rule.
func (c *Scheduler) SendDefinition(ctx context.Context, queue QueueName, d Definition) (Result, error) {
	if c.transport == TransportNATS {
		return c.natsSend(ctx, queue, d)
	}

	if err := d.check(); err != nil {
		return Result{}, err
	}

	h := http.Header{}
	set := func(name, value string) { h.Set("ce-"+name, percentEncode(value)) }
	set("specversion", "1.0")
	set("id", d.ID)
	set("source", d.Source)
	set("type", d.Type)
	for name, v := range d.Extensions {
		set(name, v)
	}

	data := d.Data
	if data == nil {
		data = []byte{}
	}

	return c.result(ctx, request{method: "POST", path: eventsPath(queue), body: data, contentType: d.DataContentType, header: h})
}

// percentEncode encodes what an HTTP header value cannot carry,
// as the CloudEvents HTTP binding does: bytes outside printable
// ASCII, space, '"' and '%'.
func percentEncode(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c <= ' ' || c >= 0x7f || c == '"' || c == '%' {
			fmt.Fprintf(&b, "%%%02X", c)
			continue
		}
		b.WriteByte(c)
	}

	return b.String()
}

// SendDefinitions sends definitions as a CloudEvents batch, at
// most MaxDefinitions, and returns one result per definition, in
// order. The error is the request's; each definition's is in its
// result.
func (c *Scheduler) SendDefinitions(ctx context.Context, queue QueueName, defs []Definition) ([]DefinitionResult, error) {
	if len(defs) == 0 || len(defs) > MaxDefinitions {
		return nil, fmt.Errorf("hydra client: %d definitions: send 1 to %d", len(defs), MaxDefinitions)
	}

	if c.transport == TransportNATS {
		// One by one, in order: the stream keeps that order.
		results := make([]DefinitionResult, len(defs))
		for i, d := range defs {
			results[i].Result, results[i].Err = c.natsSend(ctx, queue, d)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
		return results, nil
	}

	batch := make([]map[string]any, len(defs))
	for i, d := range defs {
		if err := d.check(); err != nil {
			return nil, fmt.Errorf("definition %d: %w", i, err)
		}
		m := map[string]any{"specversion": "1.0", "id": d.ID, "source": d.Source, "type": d.Type}
		for name, v := range d.Extensions {
			m[name] = v
		}
		if d.DataContentType != "" {
			m["datacontenttype"] = d.DataContentType
		}
		if d.Data != nil {
			if isJSON(d.DataContentType) && json.Valid(d.Data) {
				m["data"] = json.RawMessage(d.Data)
			} else {
				m["data_base64"] = d.Data // encoding/json writes []byte as base64
			}
		}
		batch[i] = m
	}

	body, err := json.Marshal(batch)
	if err != nil {
		return nil, fmt.Errorf("hydra client: encode: %w", err)
	}

	var out struct {
		Results []struct {
			Result
			Status int    `json:"status"`
			Error  string `json:"error"`
			Code   string `json:"code"`
			Field  string `json:"field"`
		} `json:"results"`
	}
	if _, err := c.do(ctx, request{method: "POST", path: eventsPath(queue), body: body, contentType: "application/cloudevents-batch+json"}, &out); err != nil {
		return nil, err
	}
	if len(out.Results) != len(defs) {
		return nil, fmt.Errorf("hydra client: %d results for %d definitions", len(out.Results), len(defs))
	}

	results := make([]DefinitionResult, len(defs))
	for i, r := range out.Results {
		if r.Status >= 400 {
			results[i].Err = &Error{Status: r.Status, Code: r.Code, Message: r.Error, Field: r.Field}
			continue
		}
		results[i].Result = r.Result
	}

	return results, nil
}
