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

func TestDuplicateTriggerKeepsJobs(t *testing.T) {
	now := time.Unix(100, 0)
	svc, st := newTestService(t, okExecutor{}, func() time.Time { return now })
	created, _, err := svc.Trigger(context.Background(), config.Demo(), "k10")
	if err != nil {
		t.Fatal(err)
	}
	clock := now
	advanceMany(t, svc, 10, &clock)
	again, fresh, err := svc.Trigger(context.Background(), config.Demo(), "k10")
	if err != nil {
		t.Fatal(err)
	}
	if fresh {
		t.Fatal("repeat trigger must be idempotent")
	}
	if again.ID != created.ID {
		t.Fatalf("repeat trigger must return the same pipeline, got %s want %s", again.ID, created.ID)
	}
	compile, _ := st.Job("compile")
	if compile.State != model.JobSucceeded {
		t.Fatalf("repeat trigger must not reset completed jobs, got %s", compile.State)
	}
}
