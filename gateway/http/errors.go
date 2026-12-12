package httpgateway

import (
	"errors"
	"net/http"
)

// Kinds of error a backend returns, wrapped: each answers with
// its own HTTP status.
var (
	ErrInvalid     = errors.New("invalid request")         // 400
	ErrForbidden   = errors.New("forbidden")               // 403
	ErrNotFound    = errors.New("not found")               // 404
	ErrConflict    = errors.New("conflict")                // 409
	ErrStale       = errors.New("stale change")            // 409: a newer change was saved first
	ErrUnsupported = errors.New("not supported")           // 501
	ErrUnavailable = errors.New("temporarily unavailable") // 503, with Retry-After
)

// FieldError is an invalid request naming the field, or the
// CloudEvents attribute, at fault.
type FieldError struct {
	Field string
	Err   error
}

func (e *FieldError) Error() string {
	return e.Field + ": " + e.Err.Error()
}

func (e *FieldError) Unwrap() []error { return []error{ErrInvalid, e.Err} }

// invalid reports field as invalid.
func invalid(field string, err error) error {
	return &FieldError{Field: field, Err: err}
}

// errorBody is the JSON of every error answered.
type errorBody struct {
	Error string `json:"error"`
	Code  string `json:"code"`
	Field string `json:"field,omitempty"`
}

// errorStatus returns the status and code of err.
func errorStatus(err error) (int, string) {
	switch {
	case errors.Is(err, ErrUnauthorized):
		return http.StatusUnauthorized, "unauthorized"
	case errors.Is(err, ErrForbidden):
		return http.StatusForbidden, "forbidden"
	case errors.Is(err, ErrInvalid):
		return http.StatusBadRequest, "invalid"
	case errors.Is(err, ErrNotFound):
		return http.StatusNotFound, "not_found"
	case errors.Is(err, ErrStale):
		return http.StatusConflict, "stale"
	case errors.Is(err, ErrConflict):
		return http.StatusConflict, "conflict"
	case errors.Is(err, ErrUnsupported):
		return http.StatusNotImplemented, "unsupported"
	case errors.Is(err, ErrUnavailable):
		return http.StatusServiceUnavailable, "unavailable"
	}
	return http.StatusInternalServerError, "internal"
}

// errorJSON describes err for a client. Internal errors are not
// described: they may carry store details.
func errorJSON(err error) (int, errorBody) {
	status, code := errorStatus(err)
	body := errorBody{Error: err.Error(), Code: code}
	switch status {
	case http.StatusInternalServerError:
		body.Error = "internal error"
	case http.StatusUnauthorized:
		body.Error = "unauthorized"
	case http.StatusServiceUnavailable:
		body.Error = "temporarily unavailable, retry"
	}
	if fe, ok := errors.AsType[*FieldError](err); ok {
		body.Field = fe.Field
	}
	return status, body
}
