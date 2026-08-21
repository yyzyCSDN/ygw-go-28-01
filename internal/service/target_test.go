package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"example.com/pipeliner/internal/artifact"
	"example.com/pipeliner/internal/cancel"
	"example.com/pipeliner/internal/config"
	"example.com/pipeliner/internal/gate"
	"example.com/pipeliner/internal/graph"
	"example.com/pipeliner/internal/history"
	"example.com/pipeliner/internal/model"
	"example.com/pipeliner/internal/notify"
	"example.com/pipeliner/internal/retry"
	"example.com/pipeliner/internal/runner"
	"example.com/pipeliner/internal/scheduler"
	"example.com/pipeliner/internal/store"
)

type okExecutor struct{}

func (okExecutor) Execute(job model.Job) ([]string, error) {
	return []string{"artifact-" + job.ID}, nil
}

type firstFailExecutor struct {
	runs int
}

func (e *firstFailExecutor) Execute(job model.Job) ([]string, error) {
	e.runs++
	if e.runs == 1 {
		return []string{"stale"}, errors.New("flaky")
	}
	return []string{"fresh"}, nil
}

type failIntegrationExecutor struct{}

func (failIntegrationExecutor) Execute(job model.Job) ([]string, error) {
	if job.ID == "integration" {
		return nil, errors.New("integration flaky")
	}
	return []string{"ok-" + job.ID}, nil
}

type failAllExecutor struct{}

func (failAllExecutor) Execute(job model.Job) ([]string, error) {
	return nil, errors.New("boom")
}

type failUnitExecutor struct{}

func (failUnitExecutor) Execute(job model.Job) ([]string, error) {
	if job.ID == "unit" {
		return nil, errors.New("unit flaky")
	}
	return []string{"ok"}, nil
}

func newTestService(t *testing.T, exec runner.Executor, now func() time.Time) (*Service, *store.Store) {
	t.Helper()
	st := store.New()
	def := config.Demo()
	g := graph.Build(def)
	sched := scheduler.New(st, g)
	pool := runner.NewPool(st, exec, 2, now, time.Minute)
	prop := cancel.New(st, g, now)
	gt := gate.New(st, g, now)
	artifacts := artifact.New()
	bus := notify.New()
	archive := history.New()
	svc := New(st, g, sched, pool, retry.DefaultPolicy(), prop, gt, artifacts, bus, archive, now)
	return svc, st
}

func advanceMany(t *testing.T, svc *Service, rounds int, clock *time.Time) {
	t.Helper()
	for i := 0; i < rounds; i++ {
		_, _ = svc.Advance(context.Background(), *clock)
		*clock = clock.Add(time.Second)
	}
}

func TestSkippedJobNotExecuted(t *testing.T) {
	clock := time.Unix(100, 0)
	svc, st := newTestService(t, failUnitExecutor{}, func() time.Time { return clock })
	created, _, err := svc.Trigger(context.Background(), config.Demo(), "k6")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Advance(context.Background(), clock); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(time.Second)
	if _, err := svc.Advance(context.Background(), clock); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(time.Second)
	svc.SkipStage(created.ID, "test")
	if _, err := svc.Advance(context.Background(), clock); err != nil {
		t.Fatal(err)
	}
	unit, ok := st.Job("unit")
	if !ok {
		t.Fatal("unit missing")
	}
	if unit.State != model.JobSkipped {
		t.Fatalf("conditionally skipped job must stay skipped, got %s", unit.State)
	}
	_ = created
}
