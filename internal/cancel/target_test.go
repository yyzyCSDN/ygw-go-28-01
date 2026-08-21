package cancel

import (
	"testing"
	"time"

	"example.com/pipeliner/internal/graph"
	"example.com/pipeliner/internal/model"
	"example.com/pipeliner/internal/store"
)

func newChain(t *testing.T) (*store.Store, *graph.Graph) {
	t.Helper()
	st := store.New()
	p := model.Pipeline{
		ID: "p", Name: "chain",
		Stages: []model.Stage{{Name: "s", Jobs: []string{"a", "b", "c"}}},
		Jobs: map[string]model.Job{
			"a": {ID: "a", PipelineID: "p", StageName: "s", State: model.JobQueued},
			"b": {ID: "b", PipelineID: "p", StageName: "s", State: model.JobQueued, DependsOn: []string{"a"}},
			"c": {ID: "c", PipelineID: "p", StageName: "s", State: model.JobQueued, DependsOn: []string{"b"}},
		},
	}
	if err := st.SavePipeline(p); err != nil {
		t.Fatal(err)
	}
	g := graph.Build(p)
	return st, g
}

func TestPropagateCascadesDeep(t *testing.T) {
	now := time.Unix(100, 0)
	st, g := newChain(t)
	a, _ := st.Job("a")
	a.State = model.JobFailed
	if err := st.UpdateJob(a); err != nil {
		t.Fatal(err)
	}
	prop := New(st, g, func() time.Time { return now })
	prop.Propagate("p", "a")
	c, ok := st.Job("c")
	if !ok {
		t.Fatal("job c missing")
	}
	if c.State != model.JobCanceled {
		t.Fatalf("deep downstream must be canceled, got %s", c.State)
	}
}
