package report

import "fmt"

// Table renders a pipeline report as a fixed-width table for terminals and
// logs, with one row per stage.
func Table(r PipelineReport) string {
	text := fmt.Sprintf("%-10s %7s %6s %6s %8s %9s\n", "STAGE", "TOTAL", "OK", "FAILED", "SKIPPED", "DURATION")
	for _, stage := range r.Stages {
		text += fmt.Sprintf("%-10s %7d %6d %6d %8d %9s\n",
			stage.Name, stage.Total, stage.Succeeded, stage.Failed, stage.Skipped, stage.Duration)
	}
	text += fmt.Sprintf("%-10s %7d\n", "ARTIFACTS", r.Artifacts)
	return text
}
