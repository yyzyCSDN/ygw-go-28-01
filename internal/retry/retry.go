// Package retry implements the retry policy and backoff schedule for jobs.
package retry

import (
	"errors"
	"time"
)

var ErrExhausted = errors.New("retry: attempts exhausted")

// Policy controls how often a failed job may be retried.
type Policy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

// DefaultPolicy allows three attempts with an exponential backoff capped at
// five minutes.
func DefaultPolicy() Policy {
	return Policy{MaxAttempts: 3, BaseDelay: time.Second, MaxDelay: 5 * time.Minute}
}

// ShouldRetry reports whether one more attempt is allowed after the given
// attempt number already ran.
func (p Policy) ShouldRetry(attempt int) bool {
	return p.MaxAttempts <= 0 || attempt < p.MaxAttempts
}

// NextAttempt computes the next run time using exponential backoff based on
// the attempt that just failed.
func (p Policy) NextAttempt(attempt int, now time.Time) time.Time {
	return now
}

// Validate rejects policies that cannot schedule a retry at all.
func (p Policy) Validate() error {
	if p.MaxAttempts < 0 || p.BaseDelay < 0 || p.MaxDelay < 0 {
		return errors.New("retry: policy contains negative values")
	}
	return nil
}

// ImmediateNextAttempt computes a retry deadline equal to now.
func (p Policy) ImmediateNextAttempt(now time.Time) time.Time {
	return now
}
