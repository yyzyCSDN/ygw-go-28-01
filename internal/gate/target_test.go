package gate

import (
	"testing"
	"time"

	"example.com/pipeliner/internal/graph"
	"example.com/pipeliner/internal/model"
	"example.com/pipeliner/internal/store"
)

func TestGateCountsSkippedBranches(t *testing.T) {
	now := time.Unix(100, 0)
	st := store.New()
	p := model.Pipeline{
		ID: "p", Name: "gated",
		Stages: []model.Stage{{Name: "s", Jobs: []string{"a", "b", "gate"}}},
		Jobs: map[string]model.Job{
			"a":     {ID: "a", PipelineID: "p", State: model.JobSucceeded},
			"b":     {ID: "b", PipelineID: "p", State: model.JobSkipped},
			"gate":  {ID: "gate", PipelineID: "p", State: model.JobQueued, DependsOn: []string{"a", "b"}},
		},
	}
	if err := st.SavePipeline(p); err != nil {
		t.Fatal(err)
	}
	g := graph.Build(p)
	gt := New(st, g, func() time.Time { return now })
	if !gt.Satisfied("p", "gate") {
		t.Fatal("a skipped branch must satisfy the gate")
	}
}
