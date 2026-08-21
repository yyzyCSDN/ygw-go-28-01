// Package report turns pipeline state into operator-facing stage reports.
package report

import (
	"fmt"
	"time"

	"example.com/pipeliner/internal/model"
)

// StageReport summarizes the outcome of one stage.
type StageReport struct {
	Name               string
	Total              int
	Succeeded          int
	Failed             int
	Skipped            int
	Canceled           int
	Duration           time.Duration
}

// PipelineReport is the aggregate view of a finished or running pipeline.
type PipelineReport struct {
	PipelineID string
	StartedAt  time.Time
	FinishedAt time.Time
	Success    bool
	Artifacts  int
	Stages     []StageReport
}

// Build produces a report from a pipeline and a per-stage job lister.
func Build(p model.Pipeline, jobsByStage func(string) []model.Job, artifactCount int) PipelineReport {
	report := PipelineReport{
		PipelineID: p.ID,
		StartedAt:  p.CreatedAt,
		FinishedAt: p.FinishedAt,
		Success:    p.Success(),
		Artifacts:  artifactCount,
		Stages:     make([]StageReport, 0, len(p.Stages)),
	}
	for _, stage := range p.Stages {
		jobs := jobsByStage(stage.Name)
		stageReport := StageReport{Name: stage.Name, Total: len(jobs)}
		var started, finished time.Time
		for _, job := range jobs {
			switch job.State {
			case model.JobSucceeded:
				stageReport.Succeeded++
			case model.JobFailed:
				stageReport.Failed++
			case model.JobSkipped:
				stageReport.Skipped++
			case model.JobCanceled:
				stageReport.Canceled++
			}
			if started.IsZero() || job.CreatedAt.Before(started) {
				started = job.CreatedAt
			}
			if job.FinishedAt.After(finished) {
				finished = job.FinishedAt
			}
		}
		if !started.IsZero() && !finished.IsZero() {
			stageReport.Duration = finished.Sub(started)
		}
		report.Stages = append(report.Stages, stageReport)
	}
	return report
}

// String renders a compact report for the CLI.
func (r PipelineReport) String() string {
	duration := time.Duration(0)
	if !r.FinishedAt.IsZero() {
		duration = r.FinishedAt.Sub(r.StartedAt)
	}
	text := fmt.Sprintf("pipeline=%s success=%v artifacts=%d duration=%s\n",
		r.PipelineID, r.Success, r.Artifacts, duration)
	for _, stage := range r.Stages {
		text += fmt.Sprintf("  stage=%s total=%d ok=%d failed=%d skipped=%d canceled=%d duration=%s\n",
			stage.Name, stage.Total, stage.Succeeded, stage.Failed, stage.Skipped, stage.Canceled, stage.Duration)
	}
	return text
}
