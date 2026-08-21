package scheduler

import (
	"testing"
	"time"

	"example.com/pipeliner/internal/graph"
	"example.com/pipeliner/internal/model"
	"example.com/pipeliner/internal/store"
)

// readyMap is a convenience to expose the scheduler's queued set in tests.
func (s *Scheduler) readyMap() map[string]bool { return s.ready }

func TestAdvanceSkipsBlockedJobAndKeepsItOffQueue(t *testing.T) {
	// parent (failed) <- child: child is queued, parent failed, so child must
	// be skipped and never re-enqueued on a later Advance pass.
	parent := model.Job{ID: "parent", PipelineID: "p", State: model.JobFailed}
	child := model.Job{ID: "child", PipelineID: "p", State: model.JobQueued, DependsOn: []string{"parent"}}

	pipeline := model.Pipeline{
		ID: "p",
		Stages: []model.Stage{
			{Name: "s", Jobs: []string{"parent", "child"}},
		},
		Jobs: map[string]model.Job{"parent": parent, "child": child},
	}

	st := store.New()
	_ = st.SavePipeline(pipeline)
	// Simulate the parent having already failed in the store.
	_ = st.UpdateJob(parent)

	dag := graph.Build(pipeline)
	sched := New(st, dag)

	now := time.Unix(100, 0)

	// First pass: child is blocked by the failed parent, so it is skipped and
	// removed from the queue.
	sched.Advance(pipeline, now)

	updated, _ := st.Job("child")
	if updated.State != model.JobSkipped {
		t.Fatalf("child should be skipped, got %q", updated.State)
	}
	if sched.PendingCount() != 0 {
		t.Fatalf("queue should be empty after skip, got %d", sched.PendingCount())
	}

	// Second pass: the skipped child must NOT reappear on the queue. This is
	// the regression being guarded against — the queue slot was cleared but
	// Advance was re-enqueueing terminal jobs.
	sched.Advance(pipeline, now)
	if sched.PendingCount() != 0 {
		t.Fatalf("skipped job re-entered the queue: %d", sched.PendingCount())
	}
	if sched.readyMap()["child"] {
		t.Fatalf("skipped job should not be marked ready")
	}
}
