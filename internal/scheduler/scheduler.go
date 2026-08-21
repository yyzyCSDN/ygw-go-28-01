// Package scheduler advances pipelines by feeding ready jobs to the runner
// pool and reacting to terminal job states.
package scheduler

import (
	"sort"
	"time"

	"example.com/pipeliner/internal/graph"
	"example.com/pipeliner/internal/model"
	"example.com/pipeliner/internal/store"
)

// Scheduler owns the ready queue and the advance loop of one pipeline.
type Scheduler struct {
	store  *store.Store
	graph  *graph.Graph
	queue  []string
	ready  map[string]bool
}

// New builds a scheduler for a pipeline definition.
func New(st *store.Store, g *graph.Graph) *Scheduler {
	return &Scheduler{store: st, graph: g, ready: make(map[string]bool)}
}

// Enqueue adds a job to the ready queue once.
func (s *Scheduler) Enqueue(jobID string) {
	if s.ready[jobID] {
		return
	}
	s.ready[jobID] = true
	s.queue = append(s.queue, jobID)
}

// Remove drops a job from the ready queue.
func (s *Scheduler) Remove(jobID string) {
	if !s.ready[jobID] {
		return
	}
	delete(s.ready, jobID)
	filtered := s.queue[:0]
	for _, id := range s.queue {
		if id != jobID {
			filtered = append(filtered, id)
		}
	}
	s.queue = filtered
}

// Advance scans every queued job and enqueues the ones whose dependencies are
// satisfied. It returns the number of jobs newly made ready.
func (s *Scheduler) Advance(pipeline model.Pipeline, now time.Time) int {
	added := 0
	for _, id := range s.graph.Order() {
		job, ok := pipeline.Jobs[id]
		if !ok || (job.State != model.JobQueued && job.State != model.JobSkipped) {
			continue
		}
		ready, reason := s.graph.Ready(pipeline, id, now)
		if ready || job.State == model.JobSkipped {
			s.Enqueue(id)
			added++
		} else if reason != "" {
			s.block(pipeline, id, reason, now)
		}
	}
	return added
}

// block marks a job that can no longer run because a dependency failed.
func (s *Scheduler) block(pipeline model.Pipeline, id, reason string, now time.Time) {
	job := pipeline.Jobs[id]
	job.State = model.JobSkipped
	job.LastError = reason
	job.UpdatedAt = now
	job.FinishedAt = now
	_ = s.store.UpdateJob(job)
	s.Remove(id)
}

// Next returns the highest-priority ready job and removes it from the queue.
func (s *Scheduler) Next() (model.Job, bool) {
	sort.SliceStable(s.queue, func(i, j int) bool {
		left, leftOK := s.store.Job(s.queue[i])
		right, rightOK := s.store.Job(s.queue[j])
		if leftOK && rightOK && left.Priority != right.Priority {
			return left.Priority > right.Priority
		}
		return s.queue[i] < s.queue[j]
	})
	if len(s.queue) == 0 {
		return model.Job{}, false
	}
	id := s.queue[0]
	s.queue = s.queue[1:]
	delete(s.ready, id)
	job, ok := s.store.Job(id)
	return job, ok
}

// Size reports how many jobs are currently queued.
func (s *Scheduler) Size() int {
	return len(s.queue)
}

// Canceled reports whether the pipeline was canceled; the scheduler consults
// the store so the flag is visible to every component.
func (s *Scheduler) Canceled(pipelineID string) bool {
	pipeline, ok := s.store.Pipeline(pipelineID)
	return ok && pipeline.Canceled
}

// ReadyIDs returns a snapshot of the queued job ids.
func (s *Scheduler) ReadyIDs() []string {
	return append([]string(nil), s.queue...)
}

// Graph exposes the dependency graph for recovery and inspection.
func (s *Scheduler) Graph() *graph.Graph {
	return s.graph
}

// PendingCount returns the number of ready jobs still waiting to run.
func (s *Scheduler) PendingCount() int {
	return len(s.queue)
}

// Drain removes every terminal job from the ready queue. It is used after a
// cancellation sweep so canceled jobs are not scheduled again.
func (s *Scheduler) Drain() int {
	removed := 0
	filtered := s.queue[:0]
	for _, id := range s.queue {
		job, ok := s.store.Job(id)
		if ok && job.Terminal() {
			delete(s.ready, id)
			removed++
			continue
		}
		filtered = append(filtered, id)
	}
	s.queue = filtered
	return removed
}

// BlockedCount returns the jobs whose dependencies failed or were canceled,
// meaning they can no longer run and should be skipped or canceled.
func (s *Scheduler) BlockedCount(pipeline model.Pipeline, now time.Time) int {
	blocked := 0
	for _, id := range s.graph.Order() {
		job, ok := pipeline.Jobs[id]
		if !ok || job.State != model.JobQueued {
			continue
		}
		_, reason := s.graph.Ready(pipeline, id, now)
		if reason != "" {
			blocked++
		}
	}
	return blocked
}

// RequeueSkipped returns the ids of skipped jobs that must be requeued.
func (s *Scheduler) RequeueSkipped(pipeline model.Pipeline) []string {
	ids := make([]string, 0)
	for _, id := range s.graph.Order() {
		job, ok := pipeline.Jobs[id]
		if ok && job.State == model.JobSkipped {
			ids = append(ids, id)
		}
	}
	return ids
}
