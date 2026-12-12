package client

import (
	"errors"
	"fmt"
	"net/http"
	"time"
)

// Errors an *Error matches with errors.Is, by its Code.
var (
	ErrInvalid      = errors.New("invalid request")         // 400
	ErrUnauthorized = errors.New("unauthorized")            // 401
	ErrForbidden    = errors.New("forbidden")               // 403
	ErrNotFound     = errors.New("not found")               // 404
	ErrConflict     = errors.New("conflict")                // 409
	ErrStale        = errors.New("stale change")            // 409: a newer change was stored first
	ErrUnsupported  = errors.New("not supported")           // 501
	ErrUnavailable  = errors.New("temporarily unavailable") // 503: retry after RetryAfter
)

var codeErrors = map[string]error{
	"invalid":      ErrInvalid,
	"unauthorized": ErrUnauthorized,
	"forbidden":    ErrForbidden,
	"not_found":    ErrNotFound,
	"conflict":     ErrConflict,
	"stale":        ErrStale,
	"unsupported":  ErrUnsupported,
	"unavailable":  ErrUnavailable,
}

var statusCodes = map[int]string{
	http.StatusBadRequest:            "invalid",
	http.StatusUnauthorized:          "unauthorized",
	http.StatusForbidden:             "forbidden",
	http.StatusNotFound:              "not_found",
	http.StatusMethodNotAllowed:      "not_found",
	http.StatusConflict:              "conflict",
	http.StatusNotImplemented:        "unsupported",
	http.StatusServiceUnavailable:    "unavailable",
	http.StatusRequestEntityTooLarge: "invalid",
}

// Error is an error the gateway answered, or over NATS, one the
// client found before publishing (Status 0).
type Error struct {
	Status  int    // HTTP status; 0 over NATS
	Code    string // invalid, unauthorized, forbidden, not_found, conflict, stale, unsupported, unavailable, internal
	Message string
	Field   string // the field, parameter or CloudEvents attribute at fault

	// RetryAfter is how long an unavailable gateway asks to
	// wait before retrying (Retry-After).
	RetryAfter time.Duration
}

func (e *Error) Error() string {
	msg := fmt.Sprintf("hydra gateway: %d %s", e.Status, e.Code)
	if e.Status == 0 {
		msg = "hydra: " + e.Code
	}
	if e.Message != "" {
		msg += ": " + e.Message
	}
	return msg
}

// Is matches the Err* of its Code.
func (e *Error) Is(target error) bool {
	return target != nil && codeErrors[e.Code] == target
}
