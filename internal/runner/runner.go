// Package runner owns the worker pool that claims and executes jobs.
package runner

import (
	"errors"
	"sync"
	"time"

	"example.com/pipeliner/internal/model"
	"example.com/pipeliner/internal/store"
)

var (
	ErrNotRunnable    = errors.New("runner: job is not runnable")
	ErrLeaseConflict  = errors.New("runner: lease conflict")
	ErrUnknownRunner  = errors.New("runner: unknown runner")
)

// Executor runs one job and reports its outcome and produced artifacts.
type Executor interface {
	Execute(job model.Job) ([]string, error)
}

// Pool dispatches queued jobs to a fixed set of concurrent workers.
type Pool struct {
	store    *store.Store
	exec     Executor
	workers  int
	now      func() time.Time
	leaseTTL time.Duration
	mu       sync.Mutex
	owners   map[string]string
}

// NewPool creates a runner pool with the given concurrency.
func NewPool(st *store.Store, exec Executor, workers int, now func() time.Time, leaseTTL time.Duration) *Pool {
	if workers < 1 {
		workers = 1
	}
	return &Pool{
		store: st, exec: exec, workers: workers, now: now,
		leaseTTL: leaseTTL, owners: make(map[string]string),
	}
}

// Claim atomically marks a queued job as running for a runner. It returns the
// leased job record or an error when another runner already owns the job.
func (p *Pool) Claim(pipelineID, jobID, runnerID string) (model.Job, error) {
	job, ok := p.store.Job(jobID)
	if !ok {
		return model.Job{}, ErrNotRunnable
	}
	pipeline, pipelineOK := p.store.Pipeline(job.PipelineID)
	if pipelineOK && pipeline.Canceled {
		return model.Job{}, ErrNotRunnable
	}
	now := p.now()
	if !job.Runnable(now) {
		return model.Job{}, ErrNotRunnable
	}
	p.mu.Lock()
	owner, owned := p.owners[jobID]
	if owned && owner != runnerID {
		p.mu.Unlock()
		return model.Job{}, ErrLeaseConflict
	}
	p.owners[jobID] = runnerID
	p.mu.Unlock()

	job.State = model.JobRunning
	job.Owner = runnerID
	job.LeaseEpoch++
	job.LeaseUntil = now.Add(p.leaseTTL)
	job.UpdatedAt = now
	if err := p.store.UpdateJob(job); err != nil {
		return model.Job{}, err
	}
	return job, nil
}

// Heartbeat refreshes the lease of a running job so it is not reclaimed.
func (p *Pool) Heartbeat(jobID, runnerID string, epoch uint64) (model.Job, error) {
	p.mu.Lock()
	owner, owned := p.owners[jobID]
	p.mu.Unlock()
	if !owned || owner != runnerID {
		return model.Job{}, ErrUnknownRunner
	}
	job, ok := p.store.Job(jobID)
	if !ok || job.State != model.JobRunning || job.LeaseEpoch != epoch {
		return model.Job{}, ErrLeaseConflict
	}
	job.LeaseUntil = p.now().Add(p.leaseTTL)
	if err := p.store.UpdateJob(job); err != nil {
		return model.Job{}, err
	}
	return job, nil
}

// Submit records the terminal outcome of a leased job and releases it.
func (p *Pool) Submit(jobID, runnerID string, epoch uint64, artifacts []string, cause error) (model.Job, error) {
	p.mu.Lock()
	owner, owned := p.owners[jobID]
	p.mu.Unlock()
	if !owned || owner != runnerID {
		return model.Job{}, ErrUnknownRunner
	}
	job, ok := p.store.Job(jobID)
	if !ok || job.State != model.JobRunning || job.LeaseEpoch != epoch {
		return model.Job{}, ErrLeaseConflict
	}
	now := p.now()
	if cause == nil {
		job.Artifacts = append(job.Artifacts, artifacts...)
	}
	job.UpdatedAt = now
	job.FinishedAt = now
	if cause != nil {
		job.State = model.JobFailed
		job.LastError = cause.Error()
		job.Attempt++
	} else {
		job.State = model.JobSucceeded
	}
	job.Owner = ""
	job.LeaseUntil = time.Time{}
	p.mu.Lock()
	delete(p.owners, jobID)
	p.mu.Unlock()
	if err := p.store.UpdateJob(job); err != nil {
		return model.Job{}, err
	}
	// Checkpoint only after the terminal state is persisted so crash
	// recovery never replays an already-finished job. A pre-commit
	// checkpoint snapshots a job that is still running under an active
	// lease; ReapExpired would then treat that lease as expired on
	// recovery and re-queue the job, re-running work that had already
	// succeeded.
	_ = p.store.RecordCheckpoint()
	return job, nil
}

// Execute delegates the actual job run to the configured executor.
func (p *Pool) Execute(job model.Job) ([]string, error) {
	return p.exec.Execute(job)
}

// ReapExpired resets running jobs whose lease expired back to queued so they
// can be claimed again. It returns the jobs that were recovered.
func (p *Pool) ReapExpired(now time.Time) []model.Job {
	recovered := make([]model.Job, 0)
	for _, job := range p.store.JobsByState(model.JobRunning) {
		if job.LeaseUntil.After(now) {
			continue
		}
		job.State = model.JobQueued
		job.Owner = ""
		job.LeaseUntil = time.Time{}
		job.NextAttempt = now
		_ = p.store.UpdateJob(job)
		p.mu.Lock()
		delete(p.owners, job.ID)
		p.mu.Unlock()
		recovered = append(recovered, job)
	}
	return recovered
}

// RunningCount reports how many jobs are currently leased to runners.
func (p *Pool) RunningCount() int {
	count := 0
	for _, job := range p.store.JobsByState(model.JobRunning) {
		if p.now().Before(job.LeaseUntil) {
			count++
		}
	}
	return count
}

// Stats returns a compact summary of the pool for operators.
func (p *Pool) Stats() map[string]int {
	running := p.RunningCount()
	p.mu.Lock()
	leased := len(p.owners)
	p.mu.Unlock()
	return map[string]int{"running": running, "leased": leased, "workers": p.workers}
}

// MarkLeaseExpired clears the lease fields of a running job.
func (p *Pool) MarkLeaseExpired(job model.Job) model.Job {
	job.LeaseUntil = time.Time{}
	job.Owner = ""
	return job
}
