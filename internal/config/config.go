// Package config turns a declarative pipeline description into the model
// definition, mirroring how CI systems load .gitlab-ci.yml style files.
package config

import (
	"errors"
	"fmt"

	"example.com/pipeliner/internal/model"
)

// JobSpec declares one job in a pipeline description.
type JobSpec struct {
	Command   string
	DependsOn []string
	Priority  int
	When      string
}

// StageSpec declares one stage and its jobs.
type StageSpec struct {
	Kind model.StageKind
	Jobs map[string]JobSpec
}

// PipelineSpec is the declarative input accepted by Parse.
type PipelineSpec struct {
	Name   string
	Stages map[string]StageSpec
	Order  []string
}

// Parse converts a PipelineSpec into a model.Pipeline.
func Parse(spec PipelineSpec) (model.Pipeline, error) {
	if spec.Name == "" {
		return model.Pipeline{}, errors.New("config: pipeline name required")
	}
	if len(spec.Order) == 0 {
		return model.Pipeline{}, errors.New("config: stage order required")
	}
	pipeline := model.Pipeline{Name: spec.Name}
	for _, stageName := range spec.Order {
		stageSpec, ok := spec.Stages[stageName]
		if !ok {
			return model.Pipeline{}, fmt.Errorf("config: stage %q missing", stageName)
		}
		stage := model.Stage{Name: stageName, Kind: stageSpec.Kind}
		for jobName, jobSpec := range stageSpec.Jobs {
			stage.Jobs = append(stage.Jobs, jobName)
			if pipeline.Jobs == nil {
				pipeline.Jobs = make(map[string]model.Job)
			}
			pipeline.Jobs[jobName] = model.Job{
				Command:   jobSpec.Command,
				DependsOn: jobSpec.DependsOn,
				Priority:  jobSpec.Priority,
				When:      jobSpec.When,
			}
		}
		pipeline.Stages = append(pipeline.Stages, stage)
	}
	return pipeline, pipeline.Validate()
}

// Demo returns the canonical build-test-deploy pipeline used by the demo.
func Demo() model.Pipeline {
	pipeline, _ := Parse(PipelineSpec{
		Name: "release",
		Stages: map[string]StageSpec{
			"build": {Kind: model.StageParallel, Jobs: map[string]JobSpec{
				"compile": {Command: "go build", Priority: 5},
				"lint":    {Command: "go vet", Priority: 2},
			}},
			"test": {Kind: model.StageSequential, Jobs: map[string]JobSpec{
				"unit":        {Command: "go test -short", DependsOn: []string{"compile"}, Priority: 4},
				"integration": {Command: "go test -integration", DependsOn: []string{"unit"}, Priority: 3},
			}},
			"deploy": {Kind: model.StageGate, Jobs: map[string]JobSpec{
				"gate":    {Command: "gate", DependsOn: []string{"lint", "integration"}, When: "on_success"},
				"release": {Command: "deploy", DependsOn: []string{"gate"}, Priority: 1},
			}},
		},
		Order: []string{"build", "test", "deploy"},
	})
	return pipeline
}
