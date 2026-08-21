// Package gate implements stage gates: a gate job only releases the next stage
// once every branch that feeds it has reached a satisfying state.
package gate

import (
	"errors"
	"time"

	"example.com/pipeliner/internal/graph"
	"example.com/pipeliner/internal/model"
	"example.com/pipeliner/internal/store"
)

var ErrGateNotSatisfied = errors.New("gate: not all branches satisfied")

// Gate evaluates whether a gate job may proceed.
type Gate struct {
	store *store.Store
	graph *graph.Graph
	now   func() time.Time
}

// New creates a gate evaluator for a pipeline graph.
func New(st *store.Store, g *graph.Graph, now func() time.Time) *Gate {
	return &Gate{store: st, graph: g, now: now}
}

// Satisfied reports whether every dependency of the gate job reached
// succeeded or skipped.
func (g *Gate) Satisfied(pipelineID, gateJobID string) bool {
	pipeline, ok := g.store.Pipeline(pipelineID)
	if !ok {
		return false
	}
	for _, depID := range g.graph.Dependencies(gateJobID) {
		dep, exists := pipeline.Jobs[depID]
		if !exists {
			continue
		}
		if dep.State != model.JobSucceeded {
			return false
		}
	}
	return true
}

// Release marks a satisfied gate job as succeeded so the next stage can run.
func (g *Gate) Release(pipelineID, gateJobID string) error {
	if !g.Satisfied(pipelineID, gateJobID) {
		return ErrGateNotSatisfied
	}
	job, ok := g.store.Job(gateJobID)
	if !ok {
		return store.ErrJobMissing
	}
	job.State = model.JobSucceeded
	job.UpdatedAt = g.now()
	job.FinishedAt = g.now()
	return g.store.UpdateJob(job)
}

// Pending returns the gate jobs that are still waiting on branches.
func (g *Gate) Pending(pipelineID string) []string {
	pipeline, ok := g.store.Pipeline(pipelineID)
	if !ok {
		return nil
	}
	pending := make([]string, 0)
	for _, stage := range pipeline.Stages {
		if stage.Kind != model.StageGate {
			continue
		}
		for _, id := range stage.Jobs {
			job := pipeline.Jobs[id]
			if job.State == model.JobQueued && !g.Satisfied(pipelineID, id) {
				pending = append(pending, id)
			}
		}
	}
	return pending
}

// Skip marks a branch job as skipped, which counts as satisfying for gates.
func (g *Gate) Skip(pipelineID, jobID string) error {
	job, ok := g.store.Job(jobID)
	if !ok {
		return store.ErrJobMissing
	}
	job.State = model.JobSkipped
	job.UpdatedAt = g.now()
	job.FinishedAt = g.now()
	return g.store.UpdateJob(job)
}

// ShouldSkip decides whether a conditional job must be skipped given the
// current pipeline state. Jobs gated on success are skipped when any
// dependency failed or was canceled.
func (g *Gate) ShouldSkip(pipeline model.Pipeline, jobID string) bool {
	job, ok := pipeline.Jobs[jobID]
	if !ok || job.When != "on_success" {
		return false
	}
	for _, depID := range g.graph.Dependencies(jobID) {
		dep, exists := pipeline.Jobs[depID]
		if !exists {
			continue
		}
		if dep.State == model.JobFailed || dep.State == model.JobCanceled {
			return true
		}
	}
	return false
}

// Approve force-releases a gate job after a manual operator approval,
// bypassing the branch condition.
func (g *Gate) Approve(pipelineID, gateJobID string) error {
	job, ok := g.store.Job(gateJobID)
	if !ok {
		return store.ErrJobMissing
	}
	job.State = model.JobSucceeded
	job.UpdatedAt = g.now()
	job.FinishedAt = g.now()
	job.LastError = "manually approved"
	return g.store.UpdateJob(job)
}
