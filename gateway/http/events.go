package httpgateway

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"strconv"
	"strings"
)

// CloudEvents media types (HTTP protocol binding).
const (
	mediaStructured = "application/cloudevents+json"
	mediaBatch      = "application/cloudevents-batch+json"
)

func (g *Gateway) eventRoutes(e Events) {
	// One event in binary mode (ce-* headers, the body is its
	// data) or structured mode, or a batch: definitions, as a
	// producer would publish them on the queue's definition
	// subject.
	g.handle("POST /v1/queues/{queue}/events", func(c *call) error {
		queue, err := queueOf(c)
		if err != nil {
			return err
		}
		if err := c.allow(e.DefinitionSubject(queue)); err != nil {
			return err
		}

		mt, _, _ := mime.ParseMediaType(c.r.Header.Get("Content-Type"))
		var events []Event
		switch mt {
		case mediaBatch:
			if events, err = batchEvents(c.body); err != nil {
				return err
			}
		case mediaStructured:
			ev, err := structuredEvent(c.body)
			if err != nil {
				return err
			}
			events = []Event{ev}
		default:
			events = []Event{binaryEvent(c.r.Header, c.body)}
		}

		results, err := e.Ingest(c.r.Context(), queue, events)
		if err != nil {
			return err
		}

		if mt != mediaBatch {
			if r := results[0]; r.Err != nil {
				return r.Err
			}
			return c.outcome(results[0].Outcome)
		}

		type item struct {
			*Outcome
			*errorBody
			Status int `json:"status"`
		}
		items := make([]item, len(results))
		for i, r := range results {
			if r.Err != nil {
				status, body := errorJSON(r.Err)
				items[i] = item{errorBody: &body, Status: status}
				continue
			}
			o := r.Outcome
			items[i] = item{Outcome: &o, Status: http.StatusOK}
		}
		writeJSON(c.w, http.StatusOK, map[string]any{"results": items})
		return nil
	})
}

// binaryEvent reads an event in binary mode: each attribute is a
// ce- header, percent-encoded where needed, and datacontenttype
// the Content-Type.
func binaryEvent(h http.Header, body []byte) Event {
	ev := Event{Attributes: map[string]string{}, Data: body}
	for k, v := range h {
		name, ok := strings.CutPrefix(strings.ToLower(k), "ce-")
		if !ok || name == "" || len(v) == 0 {
			continue
		}
		ev.Attributes[name] = percentDecode(v[0])
	}
	if ct := h.Get("Content-Type"); ct != "" {
		ev.Attributes["datacontenttype"] = ct
	}
	return ev
}

// percentDecode decodes %XX sequences, leaving any other
// percent sign as it is.
func percentDecode(s string) string {
	if !strings.Contains(s, "%") {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) {
			if n, err := strconv.ParseUint(s[i+1:i+3], 16, 8); err == nil {
				b.WriteByte(byte(n))
				i += 2
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// structuredEvent reads an event in structured mode: a JSON
// object of its attributes and data (a JSON value) or
// data_base64.
func structuredEvent(body []byte) (Event, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return Event{}, invalid("body", fmt.Errorf("a structured CloudEvent is a JSON object: %w", err))
	}
	return eventOf(raw)
}

func batchEvents(body []byte) ([]Event, error) {
	var raws []map[string]json.RawMessage
	if err := json.Unmarshal(body, &raws); err != nil {
		return nil, invalid("body", fmt.Errorf("a CloudEvents batch is a JSON array of objects: %w", err))
	}
	if len(raws) == 0 {
		return nil, invalid("body", errors.New("empty batch"))
	}
	if len(raws) > MaxBatch {
		return nil, invalid("body", fmt.Errorf("%d events, over %d", len(raws), MaxBatch))
	}
	events := make([]Event, len(raws))
	for i, raw := range raws {
		ev, err := eventOf(raw)
		if err != nil {
			return nil, fmt.Errorf("event %d: %w", i, err)
		}
		events[i] = ev
	}
	return events, nil
}

// eventOf converts the members of a structured event: every
// attribute to its string form (CloudEvents' canonical one for
// integers and booleans), the data to bytes.
func eventOf(raw map[string]json.RawMessage) (Event, error) {
	ev := Event{Attributes: make(map[string]string, len(raw))}
	for name, v := range raw {
		switch name {
		case "data":
			ev.Data = bytes.Clone(v)
			continue
		case "data_base64":
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return Event{}, invalid("data_base64", err)
			}
			data, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return Event{}, invalid("data_base64", err)
			}
			ev.Data = data
			continue
		}

		var s string
		if err := json.Unmarshal(v, &s); err == nil {
			ev.Attributes[name] = s
			continue
		}
		var n json.Number
		dec := json.NewDecoder(bytes.NewReader(v))
		dec.UseNumber()
		if err := dec.Decode(&n); err == nil {
			ev.Attributes[name] = n.String()
			continue
		}
		var b bool
		if err := json.Unmarshal(v, &b); err == nil {
			ev.Attributes[name] = strconv.FormatBool(b)
			continue
		}
		return Event{}, invalid(name, errors.New("an attribute is a string, a number or a boolean"))
	}

	if v, ok := raw["data"]; ok {
		ct := ev.Attributes["datacontenttype"]
		if ct == "" {
			ev.Attributes["datacontenttype"] = "application/json"
		} else if !isJSON(ct) {
			// Data of another type travels as a JSON string.
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return Event{}, invalid("data", fmt.Errorf("data of type %s is a JSON string (or use data_base64)", ct))
			}
			ev.Data = []byte(s)
		}
	}

	if _, ok := raw["data"]; ok {
		if _, both := raw["data_base64"]; both {
			return Event{}, invalid("data", errors.New("send data or data_base64, not both"))
		}
	}

	return ev, nil
}

// isJSON reports whether a media type is JSON: application/json
// or a +json suffix.
func isJSON(contentType string) bool {
	mt, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}

	return mt == "application/json" || strings.HasSuffix(mt, "+json")
}
