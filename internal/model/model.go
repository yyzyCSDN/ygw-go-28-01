// Package model defines the pipeline domain types shared by every component.
package model

import (
	"fmt"
	"time"
)

// JobState is the lifecycle state of a single job inside a pipeline.
type JobState string

const (
	JobQueued    JobState = "queued"
	JobRunning   JobState = "running"
	JobSucceeded JobState = "succeeded"
	JobFailed    JobState = "failed"
	JobSkipped   JobState = "skipped"
	JobCanceled  JobState = "canceled"
)

// StageKind describes how the jobs of a stage relate to one another.
type StageKind string

const (
	StageSequential StageKind = "sequential"
	StageParallel   StageKind = "parallel"
	StageGate       StageKind = "gate"
)

// Job is one executable unit owned by a stage.
type Job struct {
	ID          string
	PipelineID  string
	StageName   string
	Command     string
	State       JobState
	Attempt     int
	NextAttempt time.Time
	DependsOn   []string
	Producer    string
	Owner       string
	LeaseEpoch  uint64
	LeaseUntil  time.Time
	Artifacts   []string
	Priority    int
	When        string
	CreatedAt   time.Time
	UpdatedAt   time.Time
	FinishedAt  time.Time
	LastError   string
}

// Terminal reports whether the job reached a final state.
func (j Job) Terminal() bool {
	return j.State == JobSucceeded || j.State == JobFailed || j.State == JobSkipped || j.State == JobCanceled
}

// Runnable reports whether the job is ready to be claimed by a runner.
func (j Job) Runnable(now time.Time) bool {
	return j.State == JobQueued && !j.NextAttempt.After(now)
}

// Stage describes one phase of a pipeline and its job membership.
type Stage struct {
	Name      string
	Kind      StageKind
	Jobs      []string
	DependsOn []string
}

// Pipeline is the top-level workflow definition.
type Pipeline struct {
	ID         string
	Key        string
	Name       string
	Stages     []Stage
	Jobs       map[string]Job
	CreatedAt  time.Time
	Canceled   bool
	FinishedAt time.Time
}

// JobIDs returns every job id of the pipeline in definition order.
func (p Pipeline) JobIDs() []string {
	ids := make([]string, 0, len(p.Jobs))
	for _, stage := range p.Stages {
		ids = append(ids, stage.Jobs...)
	}
	return ids
}

// Terminal reports whether every job reached a final state.
func (p Pipeline) Terminal() bool {
	if len(p.Jobs) == 0 {
		return false
	}
	for _, id := range p.JobIDs() {
		if job, ok := p.Jobs[id]; ok && !job.Terminal() {
			return false
		}
	}
	return true
}

// ActiveCount returns the number of jobs that are still queued or running.
func (p Pipeline) ActiveCount() int {
	count := 0
	for _, job := range p.Jobs {
		if !job.Terminal() {
			count++
		}
	}
	return count
}

// StateCount summarizes how many jobs sit in each state.
func (p Pipeline) StateCount() map[JobState]int {
	result := make(map[JobState]int)
	for _, job := range p.Jobs {
		result[job.State]++
	}
	return result
}

// Success reports whether every job reached a successful or skipped state.
func (p Pipeline) Success() bool {
	for _, job := range p.Jobs {
		if job.State != JobSucceeded && job.State != JobSkipped {
			return false
		}
	}
	return true
}

// Snapshot returns a deep copy of the pipeline so callers can retain a
// point-in-time view without aliasing the live job map.
func (p Pipeline) Snapshot() Pipeline {
	copied := p
	copied.Stages = make([]Stage, len(p.Stages))
	copy(copied.Stages, p.Stages)
	copied.Jobs = make(map[string]Job, len(p.Jobs))
	for id, job := range p.Jobs {
		copied.Jobs[id] = job
	}
	return copied
}

// ActiveJobs returns the jobs that are still queued or running.
func (p Pipeline) ActiveJobs() []Job {
	result := make([]Job, 0)
	for _, id := range p.JobIDs() {
		if job, ok := p.Jobs[id]; ok && !job.Terminal() {
			result = append(result, job)
		}
	}
	return result
}

// String renders a compact pipeline summary for logs and the CLI.
func (p Pipeline) String() string {
	return fmt.Sprintf("pipeline=%s jobs=%d active=%d canceled=%v",
		p.ID, len(p.Jobs), p.ActiveCount(), p.Canceled)
}

// Validate checks a pipeline definition before it is accepted. It rejects
// duplicate stage names, unknown job references and dangling dependencies.
func (p Pipeline) Validate() error {
	if p.Name == "" {
		return fmt.Errorf("model: pipeline name is required")
	}
	stageNames := make(map[string]bool)
	jobIDs := make(map[string]bool)
	for _, stage := range p.Stages {
		if stage.Name == "" {
			return fmt.Errorf("model: stage name is required")
		}
		if stageNames[stage.Name] {
			return fmt.Errorf("model: duplicate stage %q", stage.Name)
		}
		stageNames[stage.Name] = true
		if len(stage.Jobs) == 0 {
			return fmt.Errorf("model: stage %q has no jobs", stage.Name)
		}
		for _, id := range stage.Jobs {
			if jobIDs[id] {
				return fmt.Errorf("model: job %q referenced twice", id)
			}
			jobIDs[id] = true
			if _, ok := p.Jobs[id]; !ok {
				return fmt.Errorf("model: job %q has no definition", id)
			}
		}
	}
	for _, stage := range p.Stages {
		for _, id := range stage.Jobs {
			for _, dep := range p.Jobs[id].DependsOn {
				if !jobIDs[dep] {
					return fmt.Errorf("model: job %q depends on unknown job %q", id, dep)
				}
			}
		}
	}
	return nil
}
