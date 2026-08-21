// Command pipeliner demonstrates the pipeline runner with a realistic
// build-test-deploy workflow: it triggers a pipeline, advances it through its
// stages, shows retry, recovery, cancellation and concurrency limiting, and
// prints the operator report.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"example.com/pipeliner/internal/artifact"
	"example.com/pipeliner/internal/cancel"
	"example.com/pipeliner/internal/config"
	"example.com/pipeliner/internal/gate"
	"example.com/pipeliner/internal/graph"
	"example.com/pipeliner/internal/history"
	"example.com/pipeliner/internal/limit"
	"example.com/pipeliner/internal/metrics"
	"example.com/pipeliner/internal/model"
	"example.com/pipeliner/internal/notify"
	"example.com/pipeliner/internal/report"
	"example.com/pipeliner/internal/retry"
	"example.com/pipeliner/internal/runner"
	"example.com/pipeliner/internal/scheduler"
	"example.com/pipeliner/internal/service"
	"example.com/pipeliner/internal/store"
)

// scriptedExecutor runs compile and lint jobs successfully, fails the
// integration job twice and then lets the pipeline continue.
type scriptedExecutor struct {
	integrationRuns int
	limiter         *limit.Limiter
	histogram       *metrics.Histogram
}

func (e *scriptedExecutor) Execute(job model.Job) ([]string, error) {
	started := time.Now()
	if e.histogram != nil {
		defer func() { e.histogram.Observe(time.Since(started)) }()
	}
	if e.limiter != nil && !e.limiter.Acquire() {
		return nil, errors.New("runner limit reached")
	}
	if e.limiter != nil {
		defer e.limiter.Release()
	}
	switch job.ID {
	case "integration":
		e.integrationRuns++
		if e.integrationRuns <= 2 {
			return nil, errors.New("integration suite flaky: connection reset")
		}
		return []string{"integration-report"}, nil
	case "lint":
		return []string{"lint-report"}, nil
	default:
		return []string{"build-" + job.ID}, nil
	}
}

func advanceRounds(ctx context.Context, svc *service.Service, rounds int, clock *time.Time, now func() time.Time) {
	for i := 0; i < rounds; i++ {
		_, _ = svc.RunUntil(ctx, 1, now)
		*clock = clock.Add(time.Second)
	}
}

func main() {
	clock := time.Unix(100, 0)
	now := func() time.Time { return clock }
	limiter := limit.New(4)
	counter := metrics.NewCounter()
	histogram := metrics.NewHistogram(time.Millisecond, 5*time.Millisecond, 20*time.Millisecond)
	st := store.New()
	artifacts := artifact.New()
	archive := history.New()
	bus := notify.New()
	bus.Subscribe(func(event model.Event) {
		counter.Inc(string(event.Type))
		if event.JobID != "" {
			fmt.Printf("[event] %s %s/%s attempt=%d\n", event.Type, event.StageName, event.JobID, event.Attempt)
		}
	})
	bus.SubscribeType(model.EventJobFailed, func(event model.Event) {
		fmt.Printf("[alert] job failed: %s/%s\n", event.StageName, event.JobID)
	})

	definition := config.Demo()
	dag := graph.Build(definition)
	fmt.Printf("dependency edges=%d cycle=%v\n", len(dag.Edges()), cycleOf(dag))
	sched := scheduler.New(st, dag)
	pool := runner.NewPool(st, &scriptedExecutor{limiter: limiter, histogram: histogram}, 2, now, time.Minute)
	prop := cancel.New(st, dag, now)
	gt := gate.New(st, dag, now)
	svc := service.New(st, dag, sched, pool, retry.DefaultPolicy(), prop, gt, artifacts, bus, archive, now)

	ctx := context.Background()
	created, fresh, err := svc.Trigger(ctx, definition, "release-v1")
	if err != nil {
		panic(err)
	}
	fmt.Printf("triggered fresh=%v pipeline=%s jobs=%d limit=%d\n",
		fresh, created.ID, len(created.Jobs), limiter.Limit())
	_ = created.Snapshot()

	advanceRounds(ctx, svc, 8, &clock, now)
	final, _ := svc.Query(created.ID)
	fmt.Printf("final states=%v artifacts=%d runners=%d archived=%d\n",
		final.StateCount(), len(svc.ArtifactList(created.ID)), pool.RunningCount(), len(svc.History()))
	advanceRounds(ctx, svc, 12, &clock, now)
	settled, _ := svc.Query(created.ID)
	fmt.Printf("settled states=%v archived=%d\n", settled.StateCount(), len(svc.History()))

	// Simulate a crash by planting an expired lease, then recover.
	expired := model.Job{
		ID: "unit", PipelineID: created.ID, StageName: "test",
		State: model.JobRunning, Owner: "stale-runner", LeaseEpoch: 9, LeaseUntil: now().Add(-time.Minute),
	}
	_ = st.UpdateJob(expired)
	_ = svc.Recover(ctx, now())
	recovered, _ := svc.Query(created.ID)
	fmt.Printf("after recovery active=%d stats=%v\n", recovered.ActiveCount(), svc.Stats())

	// Run a second pipeline and cancel it.
	second, _, err := svc.Trigger(ctx, config.Demo(), "release-v2")
	if err == nil {
		_ = svc.Cancel(ctx, second.ID)
		_, _ = svc.Advance(ctx, now())
		current, _ := svc.Query(second.ID)
		fmt.Printf("canceled pipeline states=%v events=%d\n", current.StateCount(), len(svc.Events()))
		skipped := prop.CancelStage(second.ID, "test")
		fmt.Printf("canceled_test_stage=%d reachable(release->compile)=%v finished=%d approved=%v\n",
			skipped, dag.Reachable("release", "compile"), len(st.FinishedPipelines()),
			gt.Approve(second.ID, "gate") == nil)
		skippedJobs := svc.SkipStage(second.ID, "deploy")
		current, _ = svc.Query(second.ID)
		fmt.Printf("skip_stage_deploy=%d active=%d pool_stats=%v job_count=%d\n",
			skippedJobs, len(current.ActiveJobs()), pool.Stats(), st.JobCount())
		fmt.Printf("blocked=%d deps(release)=%v errored=%d\n",
			sched.BlockedCount(second, now()), svc.DependencyChain("release"), len(st.ErroredJobs(created.ID)))
	}

	fmt.Print(svc.Report())
	fmt.Print(report.Table(svc.Report()))
	fmt.Printf("history=%d pruned=%d limiter_available=%d counters=%v histogram=%v total=%d\n",
		len(svc.History()), archive.Prune(10), limiter.Available(),
		counter.Snapshot(), histogram.Snapshot(), histogram.Total())
	fmt.Printf("names=%v terminal_jobs=%d ancestors(release)=%v pending=%d drain=%d\n",
		st.Names(), st.TerminalCount(created.ID), dag.Ancestors("release"),
		sched.PendingCount(), sched.Drain())
	_ = artifacts.Verify("release")
	checkpoint := st.Snapshot()
	st.Restore(checkpoint)
	fmt.Printf("restored=%d snapshot_jobs=%d summary=%v\n",
		st.JobCount(), len(st.JobsByPipeline(created.ID)), bus.StageSummary())
}

func cycleOf(g *graph.Graph) bool {
	_, found := g.DetectCycle()
	return found
}
