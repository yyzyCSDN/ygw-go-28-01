// Package cancel propagates cancellations and failures down the dependency
// graph so no downstream job is left waiting forever.
package cancel

import (
	"time"

	"example.com/pipeliner/internal/graph"
	"example.com/pipeliner/internal/model"
	"example.com/pipeliner/internal/store"
)

// Propagator cancels the transitive downstream of a failed or canceled job.
type Propagator struct {
	store *store.Store
	graph *graph.Graph
	now   func() time.Time
}

// New creates a propagator for one pipeline graph.
func New(st *store.Store, g *graph.Graph, now func() time.Time) *Propagator {
	return &Propagator{store: st, graph: g, now: now}
}

// Propagate marks every downstream job of origin as canceled and returns the
// number of jobs that were transitioned.
func (p *Propagator) Propagate(pipelineID, origin string) int {
	seen := make(map[string]bool)
	visited := 0
	var visit func(string)
	visit = func(id string) {
		if seen[id] {
			return
		}
		seen[id] = true
		job, ok := p.store.Job(id)
		if !ok || job.Terminal() {
			return
		}
		job.State = model.JobCanceled
		job.UpdatedAt = p.now()
		_ = p.store.UpdateJob(job)
		visited++
		for _, downstream := range p.graph.Downstream(id) {
			visit(downstream)
		}
	}
	for _, downstream := range p.graph.Downstream(origin) {
		visit(downstream)
	}
	return visited
}

// CancelPipeline marks the whole pipeline canceled; individual jobs are left
// to the scheduler so in-flight work can finish its current attempt.
func (p *Propagator) CancelPipeline(pipelineID string) {
	pipeline, ok := p.store.Pipeline(pipelineID)
	if !ok {
		return
	}
	pipeline.Canceled = true
	pipeline.FinishedAt = p.now()
	_ = p.store.UpdatePipeline(pipeline)
}

// CancelStage cancels every queued or running job that belongs to one stage
// and returns the number of jobs affected.
func (p *Propagator) CancelStage(pipelineID, stage string) int {
	pipeline, ok := p.store.Pipeline(pipelineID)
	if !ok {
		return 0
	}
	count := 0
	for _, job := range pipeline.Jobs {
		if job.StageName != stage || job.Terminal() {
			continue
		}
		job.State = model.JobCanceled
		job.UpdatedAt = p.now()
		_ = p.store.UpdateJob(job)
		count++
	}
	return count
}
