package model

import "time"

// EventType classifies the notifications produced by the pipeline service.
type EventType string

const (
	EventJobQueued    EventType = "job_queued"
	EventJobRunning   EventType = "job_running"
	EventJobSucceeded EventType = "job_succeeded"
	EventJobFailed    EventType = "job_failed"
	EventJobSkipped   EventType = "job_skipped"
	EventJobCanceled  EventType = "job_canceled"
	EventRetryScheduled EventType = "job_retry_scheduled"
)

// Event is an immutable notification emitted when a job changes state.
type Event struct {
	Type       EventType
	PipelineID string
	JobID      string
	StageName  string
	At         time.Time
	Attempt    int
	Reason     string
}

// FromJob builds the event that corresponds to a job's current state.
func FromJob(job Job, at time.Time, reason string) Event {
	kind := EventType("job_" + string(job.State))
	return Event{
		Type:       kind,
		PipelineID: job.PipelineID,
		JobID:      job.ID,
		StageName:  job.StageName,
		At:         at,
		Attempt:    job.Attempt,
		Reason:     reason,
	}
}
