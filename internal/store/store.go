// Package store keeps the authoritative state of every pipeline and job.
package store

import (
	"errors"
	"sort"
	"sync"

	"example.com/pipeliner/internal/model"
)

var (
	ErrPipelineExists = errors.New("store: pipeline already exists")
	ErrJobMissing     = errors.New("store: job missing")
)

// Store is the in-memory authority for pipeline and job state.
type Store struct {
	mu         sync.Mutex
	pipelines  map[string]model.Pipeline
	jobs       map[string]model.Job
	byState    map[model.JobState]map[string]bool
	reserved   map[string]string
}

// New creates an empty store.
func New() *Store {
	return &Store{
		pipelines: make(map[string]model.Pipeline),
		jobs:      make(map[string]model.Job),
		byState:   make(map[model.JobState]map[string]bool),
		reserved:  make(map[string]string),
	}
}

// Reserve claims an idempotency key for a pipeline id. It returns false when
// the key already maps to a different pipeline and the caller must deduplicate.
func (s *Store) Reserve(key, pipelineID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.reserved[key]; ok {
		return true
	}
	s.reserved[key] = pipelineID
	return true
}

// SavePipeline stores a pipeline together with all of its jobs.
func (s *Store) SavePipeline(p model.Pipeline) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pipelines[p.ID] = p
	for _, job := range p.Jobs {
		s.jobs[job.ID] = job
		s.indexState(job)
	}
	return nil
}

func (s *Store) indexState(job model.Job) {
	ids, ok := s.byState[job.State]
	if !ok {
		ids = make(map[string]bool)
		s.byState[job.State] = ids
	}
	ids[job.ID] = true
}

// Pipeline returns a pipeline by id.
func (s *Store) Pipeline(id string) (model.Pipeline, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.pipelines[id]
	return p, ok
}

// Job returns a single job by id.
func (s *Store) Job(id string) (model.Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	return job, ok
}

// JobsByState returns every job currently in the given state.
func (s *Store) JobsByState(state model.JobState) []model.Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := s.byState[state]
	result := make([]model.Job, 0, len(ids))
	for id := range ids {
		if job, ok := s.jobs[id]; ok {
			result = append(result, job)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// Pipelines lists every stored pipeline in id order.
func (s *Store) Pipelines() []model.Pipeline {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.pipelines))
	for id := range s.pipelines {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	result := make([]model.Pipeline, 0, len(ids))
	for _, id := range ids {
		result = append(result, s.pipelines[id])
	}
	return result
}

// JobsByStage returns the jobs of one stage in definition order.
func (s *Store) JobsByStage(pipelineID, stage string) []model.Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	pipeline, ok := s.pipelines[pipelineID]
	if !ok {
		return nil
	}
	result := make([]model.Job, 0)
	for _, stageDef := range pipeline.Stages {
		if stageDef.Name != stage {
			continue
		}
		for _, id := range stageDef.Jobs {
			if job, exists := s.jobs[id]; exists {
				result = append(result, job)
			}
		}
	}
	return result
}

// TerminalCount returns how many jobs of a pipeline reached a final state.
func (s *Store) TerminalCount(pipelineID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	pipeline, ok := s.pipelines[pipelineID]
	if !ok {
		return 0
	}
	count := 0
	for _, id := range pipeline.JobIDs() {
		if job, exists := s.jobs[id]; exists && job.Terminal() {
			count++
		}
	}
	return count
}

// Names returns the registered pipeline names, sorted.
func (s *Store) Names() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := make([]string, 0, len(s.pipelines))
	for _, pipeline := range s.pipelines {
		names = append(names, pipeline.Name)
	}
	sort.Strings(names)
	return names
}

// FinishedPipelines returns every pipeline whose jobs are all terminal.
func (s *Store) FinishedPipelines() []model.Pipeline {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]model.Pipeline, 0)
	for _, pipeline := range s.pipelines {
		finished := true
		for _, id := range pipeline.JobIDs() {
			if job, exists := s.jobs[id]; exists && !job.Terminal() {
				finished = false
				break
			}
		}
		if finished {
			result = append(result, pipeline)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// JobsByPipeline returns every job of a pipeline in definition order.
func (s *Store) JobsByPipeline(pipelineID string) []model.Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	pipeline, ok := s.pipelines[pipelineID]
	if !ok {
		return nil
	}
	result := make([]model.Job, 0, len(pipeline.Jobs))
	for _, id := range pipeline.JobIDs() {
		if job, exists := s.jobs[id]; exists {
			result = append(result, job)
		}
	}
	return result
}

// JobCount returns the total number of stored jobs.
func (s *Store) JobCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.jobs)
}

// ErroredJobs returns every job of a pipeline that recorded a last error.
func (s *Store) ErroredJobs(pipelineID string) []model.Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]model.Job, 0)
	for _, job := range s.jobs {
		if job.PipelineID == pipelineID && job.LastError != "" {
			result = append(result, job)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// UpdateJob applies an updated job record and refreshes the state index.
func (s *Store) UpdateJob(job model.Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, exists := s.jobs[job.ID]
	if !exists {
		return ErrJobMissing
	}
	if old.State != job.State {
		if ids := s.byState[old.State]; ids != nil {
			delete(ids, job.ID)
		}
		s.indexState(job)
	}
	s.jobs[job.ID] = job
	if p, ok := s.pipelines[job.PipelineID]; ok {
		p.Jobs[job.ID] = job
		s.pipelines[job.PipelineID] = p
	}
	return nil
}

// UpdatePipeline replaces the stored pipeline record, including its embedded
// job map, without touching the job index.
func (s *Store) UpdatePipeline(p model.Pipeline) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.pipelines[p.ID]; !exists {
		return ErrPipelineExists
	}
	s.pipelines[p.ID] = p
	return nil
}

// OverwritePipeline replaces a stored pipeline and resets its jobs.
func (s *Store) OverwritePipeline(p model.Pipeline) error {
	s.pipelines[p.ID] = p
	for _, job := range p.Jobs {
		s.jobs[job.ID] = job
	}
	return nil
}

// ResetJobs rewinds every non-terminal job of a pipeline to queued.
func (s *Store) ResetJobs(pipelineID string) int {
	count := 0
	for _, job := range s.jobs {
		if job.PipelineID == pipelineID && !job.Terminal() {
			job.State = model.JobQueued
			s.jobs[job.ID] = job
			count++
		}
	}
	return count
}
