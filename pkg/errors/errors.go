// Package errors marks errors as retryable or not.
//
// Deprecated: nothing in hydra reads these marks: a failed job is
// retried until it has used MaxAttempts, whatever its error. To
// stop retrying, give the job fewer attempts. This package will
// be removed in 0.3.0.
package errors

import (
	"errors"
)

type RetryableError struct {
	Err error
}

func (e RetryableError) Error() string { return e.Err.Error() }

func Retryable(err error) error { return RetryableError{Err: err} }

func IsRetryable(err error) bool {
	var retryable RetryableError
	return errors.As(err, &retryable)
}

type NonRetryableError struct {
	Err error
}

func (e NonRetryableError) Error() string { return e.Err.Error() }

func NonRetryable(err error) error { return NonRetryableError{Err: err} }

func IsNonRetryable(err error) bool {
	var nonRetryable NonRetryableError
	return errors.As(err, &nonRetryable)
}
