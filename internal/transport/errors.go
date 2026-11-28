package transport

import (
	"errors"
	"fmt"
)

var ErrInvalid = errors.New("transport: invalid input")

type RetryableError struct {
	Op  string
	Err error
}

func (e *RetryableError) Error() string { return fmt.Sprintf("%s: retryable: %v", e.Op, e.Err) }

func (e *RetryableError) Unwrap() error { return e.Err }

type PermanentError struct {
	Op  string
	Err error
}

func (e *PermanentError) Error() string { return fmt.Sprintf("%s: permanent: %v", e.Op, e.Err) }

func (e *PermanentError) Unwrap() error { return e.Err }

func Retryable(op string, err error) error {
	if err == nil || isClassified(err) {
		return err
	}
	return &RetryableError{Op: op, Err: err}
}

func Permanent(op string, err error) error {
	if err == nil || isClassified(err) {
		return err
	}
	return &PermanentError{Op: op, Err: err}
}

func IsRetryable(err error) bool {
	var r *RetryableError
	return errors.As(err, &r)
}

// IsPermanent reports whether a non-nil err is not marked retryable: unclassified errors are permanent.
func IsPermanent(err error) bool {
	return err != nil && !IsRetryable(err)
}

func isClassified(err error) bool {
	var r *RetryableError
	var p *PermanentError
	return errors.As(err, &r) || errors.As(err, &p)
}

func invalid(format string, args ...any) error {
	return &PermanentError{Op: "validate", Err: fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))}
}
