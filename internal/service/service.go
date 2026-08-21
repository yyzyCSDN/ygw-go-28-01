// Package service is the orchestration entry point of the pipeline runner: it
// triggers pipelines, advances their jobs, recovers after crashes and answers
// queries.
package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/spaolacci/murmur3"

	"example.com/pipeliner/internal/artifact"
	"example.com/pipeliner/internal/cancel"
	"example.com/pipeliner/internal/gate"
	"example.com/pipeliner/internal/graph"
	"example.com/pipeliner/internal/history"
	"example.com/pipeliner/internal/model"
	"example.com/pipeliner/internal/notify"
	"example.com/pipeliner/internal/report"
	"example.com/pipeliner/internal/retry"
	"example.com/pipeliner/internal/runner"
	"example.com/pipeliner/internal/scheduler"
	"example.com/pipeliner/internal/store"
)

var (
	ErrCanceled   = errors.New("service: pipeline canceled")
	ErrTerminated = errors.New("service: pipeline already finished")
)

// Service composes the pipeline components behind a small public API. It
// drives a single pipeline so the advance loop stays deterministic.
type Service struct {
	store      *store.Store
	graph      *graph.Graph
	scheduler  *scheduler.Scheduler
	pool       *runner.Pool
	retry      retry.Policy
	cancel     *cancel.Propagator
	gate       *gate.Gate
	now        func() time.Time
	mu         sync.Mutex
	events     []model.Event
	pipelineID string
	artifacts  *artifact.Store
	bus        *notify.Bus
	archive    *history.Archive
}

// New assembles a service from its collaborators.
func New(
	st *store.Store,
	g *graph.Graph,
	sched *scheduler.Scheduler,
	pool *runner.Pool,
	policy retry.Policy,
	prop *cancel.Propagator,
	gt *gate.Gate,
	artifacts *artifact.Store,
	bus *notify.Bus,
	archive *history.Archive,
	now func() time.Time,
) *Service {
	if now == nil {
		now = time.Now
	}
	return &Service{
		store: st, graph: g, scheduler: sched, pool: pool,
		retry: policy, cancel: prop, gate: gt, now: now,
		artifacts: artifacts, bus: bus, archive: archive,
	}
}

// Trigger creates a pipeline from a definition under an idempotency key. A
// repeated trigger returns the already-registered pipeline without executing
// anything again.
func (s *Service) Trigger(ctx context.Context, definition model.Pipeline, key string) (model.Pipeline, bool, error) {
	if err := ctx.Err(); err != nil {
		return model.Pipeline{}, false, err
	}
	if definition.Name == "" {
		return model.Pipeline{}, false, errors.New("service: pipeline name required")
	}
	if err := definition.Validate(); err != nil {
		return model.Pipeline{}, false, err
	}
	g := graph.Build(definition)
	if cycle, found := g.DetectCycle(); found {
		return model.Pipeline{}, false, fmt.Errorf("service: pipeline has dependency cycle %v", cycle)
	}
	pipelineID := fmt.Sprintf("pipe-%08x", murmur3.Sum32([]byte(key)))
	if !s.store.Reserve(key, pipelineID) {
		existing, ok := s.store.Pipeline(pipelineID)
		if !ok {
			return model.Pipeline{}, false, errors.New("service: idempotency key conflict")
		}
		return existing, false, nil
	}
	definition.ID = pipelineID
	definition.Key = key
	definition.CreatedAt = s.now()
	normalized := make([]model.Stage, 0, len(definition.Stages))
	jobMap := make(map[string]model.Job)
	for _, stage := range definition.Stages {
		jobIDs := make([]string, 0, len(stage.Jobs))
		for _, jobID := range stage.Jobs {
			job := definition.Jobs[jobID]
			job.ID = jobID
			job.PipelineID = pipelineID
			job.StageName = stage.Name
			job.State = model.JobQueued
			job.CreatedAt = s.now()
			job.NextAttempt = s.now()
			jobMap[jobID] = job
			jobIDs = append(jobIDs, jobID)
		}
		stage.Jobs = jobIDs
		normalized = append(normalized, stage)
	}
	definition.Stages = normalized
	definition.Jobs = jobMap
	if err := s.store.SavePipeline(definition); err != nil {
		return model.Pipeline{}, false, err
	}
	if s.pipelineID == "" {
		s.pipelineID = pipelineID
	}
	s.emit(model.FromJob(model.Job{PipelineID: pipelineID}, s.now(), "triggered"))
	return definition, true, nil
}

// Advance runs one scheduling pass: ready jobs are queued, satisfied gates
// are released, queued jobs are executed and their outcomes are handled.
func (s *Service) Advance(ctx context.Context, now time.Time) ([]model.Event, error) {
	pipeline, ok := s.store.Pipeline(s.pipelineID)
	if !ok {
		return nil, store.ErrPipelineExists
	}
	if pipeline.Terminal() {
		return nil, ErrTerminated
	}
	if pipeline.Canceled {
		return nil, ErrCanceled
	}
	s.scheduler.Advance(pipeline, now)
	for _, id := range pipeline.JobIDs() {
		if pipeline.Jobs[id].State != model.JobQueued {
			continue
		}
		if s.gate.ShouldSkip(pipeline, id) {
			_ = s.gate.Skip(pipeline.ID, id)
			s.scheduler.Remove(id)
			s.emit(model.FromJob(pipeline.Jobs[id], now, "conditional skip"))
		}
	}
	for _, id := range s.gate.Pending(pipeline.ID) {
		if err := s.gate.Release(pipeline.ID, id); err == nil {
			s.emit(model.FromJob(model.Job{ID: id, PipelineID: pipeline.ID, StageName: "gate"}, now, "gate released"))
		}
	}
	for {
		job, ok := s.scheduler.Next()
		if !ok {
			break
		}
		if err := ctx.Err(); err != nil {
			return s.events, err
		}
		s.runJob(job, now)
	}
	current, ok := s.store.Pipeline(s.pipelineID)
	if ok && current.Terminal() && current.FinishedAt.IsZero() {
		current.FinishedAt = now
		_ = s.store.UpdatePipeline(current)
		if s.archive != nil {
			s.archive.Archive(current)
		}
	}
	return s.events, nil
}

func (s *Service) runJob(job model.Job, now time.Time) {
	leased, err := s.pool.Claim(job.PipelineID, job.ID, "service-runner")
	if err != nil {
		return
	}
	artifacts, runErr := s.pool.Execute(leased)
	terminal, submitErr := s.pool.Submit(leased.ID, leased.Owner, leased.LeaseEpoch, artifacts, runErr)
	if submitErr != nil {
		return
	}
	if runErr == nil {
		for _, name := range artifacts {
			_ = s.artifacts.Upload(artifact.Artifact{
				ID:         terminal.ID + ":" + name,
				PipelineID: terminal.PipelineID,
				JobID:      terminal.ID,
				Name:       name,
				Size:       int64(len(name)),
				Hash:       name,
				UploadedAt: now,
			})
		}
		s.emit(model.FromJob(terminal, now, ""))
		s.checkpoint()
		return
	}
	if s.retry.ShouldRetry(terminal.Attempt) {
		terminal.State = model.JobQueued
		terminal.NextAttempt = s.retry.NextAttempt(terminal.Attempt, now)
		terminal.Artifacts = nil
		terminal.Owner = ""
		terminal.LeaseUntil = time.Time{}
		terminal.UpdatedAt = now
		_ = s.store.UpdateJob(terminal)
		s.scheduler.Enqueue(terminal.ID)
		s.emit(model.FromJob(terminal, now, terminal.LastError))
		s.checkpoint()
		return
	}
	s.cancel.Propagate(terminal.PipelineID, terminal.ID)
	s.emit(model.FromJob(terminal, now, terminal.LastError))
	s.checkpoint()
}

// Recover resets expired running jobs back to queued and rebuilds the
// scheduler queue after a crash.
func (s *Service) Recover(ctx context.Context, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	recovered := s.store.JobsByState(model.JobRunning)
	for _, job := range recovered {
		job.State = model.JobQueued
		job.Owner = ""
		job.LeaseUntil = time.Time{}
		job.NextAttempt = now
		_ = s.store.UpdateJob(job)
		s.scheduler.Enqueue(job.ID)
	}
	for _, job := range s.store.JobsByState(model.JobQueued) {
		s.scheduler.Enqueue(job.ID)
	}
	s.emit(model.FromJob(model.Job{}, now, fmt.Sprintf("recovered=%d", len(recovered))))
	return nil
}

// Cancel cancels the pipeline and all not-yet-finished queued jobs.
func (s *Service) Cancel(ctx context.Context, pipelineID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.cancel.CancelPipeline(pipelineID)
	for _, job := range s.store.JobsByState(model.JobQueued) {
		job.State = model.JobCanceled
		job.UpdatedAt = s.now()
		_ = s.store.UpdateJob(job)
		s.scheduler.Remove(job.ID)
	}
	s.emit(model.FromJob(model.Job{PipelineID: pipelineID}, s.now(), "pipeline canceled"))
	return nil
}

// Query returns the current pipeline record.
func (s *Service) Query(pipelineID string) (model.Pipeline, error) {
	pipeline, ok := s.store.Pipeline(pipelineID)
	if !ok {
		return model.Pipeline{}, store.ErrPipelineExists
	}
	return pipeline, nil
}

// Events returns every event collected so far.
func (s *Service) Events() []model.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]model.Event(nil), s.events...)
}

func (s *Service) emit(event model.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
	if s.bus != nil {
		s.bus.Publish(event)
	}
}

// checkpoint persists the current store snapshot; crash recovery picks up
// from the latest checkpoint.
func (s *Service) checkpoint() {
	_ = s.store.RecordCheckpoint()
}

// RunUntil advances the pipeline up to rounds times or until it finishes.
func (s *Service) RunUntil(ctx context.Context, rounds int, now func() time.Time) ([]model.Event, error) {
	for i := 0; i < rounds; i++ {
		if err := ctx.Err(); err != nil {
			return s.events, err
		}
		pipeline, ok := s.store.Pipeline(s.pipelineID)
		if !ok {
			return s.events, store.ErrPipelineExists
		}
		if pipeline.Terminal() {
			break
		}
		if _, err := s.Advance(ctx, now()); err != nil {
			return s.events, err
		}
	}
	return s.events, nil
}

// ArtifactList returns every artifact produced by a pipeline.
func (s *Service) ArtifactList(pipelineID string) []artifact.Artifact {
	return s.artifacts.ForPipeline(pipelineID)
}

// Stats summarizes the pipeline for operators.
func (s *Service) Stats() map[string]int {
	pipeline, ok := s.store.Pipeline(s.pipelineID)
	if !ok {
		return map[string]int{}
	}
	result := map[string]int{"jobs": len(pipeline.Jobs), "active": pipeline.ActiveCount()}
	for state, count := range pipeline.StateCount() {
		result[string(state)] = count
	}
	return result
}

// HistoryCount returns the number of archived, finished pipelines.
func (s *Service) HistoryCount() int {
	if s.archive == nil {
		return 0
	}
	return s.archive.Count()
}

// History returns the archived, finished pipelines.
func (s *Service) History() []model.Pipeline {
	if s.archive == nil {
		return nil
	}
	return s.archive.List()
}

// Report renders the operator-facing report of the current pipeline.
func (s *Service) Report() report.PipelineReport {
	pipeline, ok := s.store.Pipeline(s.pipelineID)
	if !ok {
		return report.PipelineReport{}
	}
	return report.Build(pipeline, func(stage string) []model.Job {
		return s.store.JobsByStage(pipeline.ID, stage)
	}, len(s.ArtifactList(pipeline.ID)))
}

// SkipStage marks every queued job of a stage as skipped and returns the
// number of jobs affected.
func (s *Service) SkipStage(pipelineID, stage string) int {
	skipped := 0
	for _, job := range s.store.JobsByStage(pipelineID, stage) {
		if job.State != model.JobQueued {
			continue
		}
		job.State = model.JobSkipped
		job.UpdatedAt = s.now()
		job.FinishedAt = s.now()
		_ = s.store.UpdateJob(job)
		s.scheduler.Remove(job.ID)
		skipped++
	}
	return skipped
}

// DependencyChain returns the transitive dependencies of one job.
func (s *Service) DependencyChain(jobID string) []string {
	return s.graph.Ancestors(jobID)
}

// resetRunning marks every running job as queued after a crash.
func (s *Service) resetRunning(now time.Time) []model.Job {
	jobs := s.store.JobsByState(model.JobRunning)
	for i := range jobs {
		jobs[i].State = model.JobQueued
		jobs[i].NextAttempt = now
		_ = s.store.UpdateJob(jobs[i])
	}
	return jobs
}
