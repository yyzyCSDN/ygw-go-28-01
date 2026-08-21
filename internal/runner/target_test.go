package runner

import (
	"testing"
	"time"

	"example.com/pipeliner/internal/model"
	"example.com/pipeliner/internal/store"
)

type runnerOK struct{}

func (runnerOK) Execute(job model.Job) ([]string, error) {
	return []string{"out"}, nil
}

func TestCheckpointPrecedesCommit(t *testing.T) {
	now := time.Unix(100, 0)
	st := store.New()
	p := model.Pipeline{
		ID: "p", Name: "x",
		Stages: []model.Stage{{Name: "s", Jobs: []string{"j"}}},
		Jobs: map[string]model.Job{"j": {ID: "j", PipelineID: "p", StageName: "s", State: model.JobQueued}},
	}
	if err := st.SavePipeline(p); err != nil {
		t.Fatal(err)
	}
	pool := NewPool(st, runnerOK{}, 1, func() time.Time { return now }, time.Minute)
	leased, err := pool.Claim("p", "j", "r1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Submit("j", "r1", leased.LeaseEpoch, []string{"out"}, nil); err != nil {
		t.Fatal(err)
	}
	state := ""
	for _, job := range st.LastCheckpoint().Jobs {
		if job.ID == "j" {
			state = string(job.State)
			break
		}
	}
	if state != "succeeded" {
		t.Fatalf("checkpoint must reflect the committed success, got %s", state)
	}
}
