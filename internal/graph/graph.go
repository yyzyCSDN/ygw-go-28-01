// Package graph resolves the dependency structure of a pipeline and decides
// which jobs are ready to run.
package graph

import (
	"time"

	"example.com/pipeliner/internal/model"
)

// Graph indexes a pipeline's dependency edges in both directions and keeps a
// stable topological order of its jobs.
type Graph struct {
	deps  map[string][]string
	downs map[string][]string
	order []string
}

// Build derives the dependency index from a pipeline definition. A job's
// DependsOn entries are resolved against the stage jobs and job ids of the
// pipeline; unresolved references are ignored so a definition stays valid.
func Build(p model.Pipeline) *Graph {
	known := make(map[string]bool, len(p.Jobs))
	for id := range p.Jobs {
		known[id] = true
	}
	g := &Graph{
		deps:  make(map[string][]string),
		downs: make(map[string][]string),
	}
	for _, stage := range p.Stages {
		stageJobs := make(map[string]bool, len(stage.Jobs))
		for _, id := range stage.Jobs {
			stageJobs[id] = true
			if _, ok := g.deps[id]; !ok {
				g.deps[id] = make([]string, 0)
			}
		}
		for _, id := range stage.Jobs {
			job, ok := p.Jobs[id]
			if !ok {
				continue
			}
			seen := make(map[string]bool)
			for _, dep := range job.DependsOn {
				if !known[dep] || dep == id || seen[dep] {
					continue
				}
				seen[dep] = true
				g.deps[id] = append(g.deps[id], dep)
				g.downs[dep] = append(g.downs[dep], id)
			}
			if stage.Kind == model.StageSequential {
				for index, other := range stage.Jobs {
					if index == 0 || other == id || seen[other] {
						continue
					}
					if isBefore(other, id, stage.Jobs) {
						g.deps[id] = append(g.deps[id], other)
						g.downs[other] = append(g.downs[other], id)
					}
				}
			}
		}
	}
	g.order = topoSort(p.JobIDs(), g.deps)
	return g
}

func isBefore(a, b string, order []string) bool {
	ia, ib := -1, -1
	for i, id := range order {
		if id == a {
			ia = i
		}
		if id == b {
			ib = i
		}
	}
	return ia >= 0 && ib >= 0 && ia < ib
}

func topoSort(ids []string, deps map[string][]string) []string {
	visited := make(map[string]bool)
	order := make([]string, 0, len(ids))
	var visit func(string)
	visit = func(id string) {
		if visited[id] {
			return
		}
		visited[id] = true
		for _, dep := range deps[id] {
			visit(dep)
		}
		order = append(order, id)
	}
	for _, id := range ids {
		visit(id)
	}
	return order
}

// Dependencies returns the job ids a job waits on.
func (g *Graph) Dependencies(id string) []string {
	return append([]string(nil), g.deps[id]...)
}

// Downstream returns the job ids that depend on a job.
func (g *Graph) Downstream(id string) []string {
	return append([]string(nil), g.downs[id]...)
}

// Descendants returns the transitive closure of jobs that depend on a job,
// mirroring Ancestors in the opposite direction. Propagate uses this so a
// failure cancels every downstream layer, not just the immediate children.
func (g *Graph) Descendants(id string) []string {
	seen := make(map[string]bool)
	result := make([]string, 0)
	var visit func(string)
	visit = func(jobID string) {
		for _, down := range g.downs[jobID] {
			if seen[down] {
				continue
			}
			seen[down] = true
			result = append(result, down)
			visit(down)
		}
	}
	visit(id)
	return result
}

// Order returns the topological order of all jobs.
func (g *Graph) Order() []string {
	return append([]string(nil), g.order...)
}

// Ready decides whether a queued job may run at now. A job is ready when every
// dependency reached a terminal state that allows continuation (succeeded or
// skipped) and the retry window has elapsed. Dependencies that failed or were
// canceled leave the job blocked so the cancel propagator can finish the job.
func (g *Graph) Ready(p model.Pipeline, id string, now time.Time) (bool, string) {
	job, ok := p.Jobs[id]
	if !ok || job.State != model.JobQueued || job.NextAttempt.After(now) {
		return false, ""
	}
	for _, depID := range g.deps[id] {
		dep, exists := p.Jobs[depID]
		if !exists {
			continue
		}
		switch dep.State {
		case model.JobSucceeded, model.JobSkipped:
			continue
		case model.JobFailed:
			return false, "dependency " + depID + " did not succeed"
		case model.JobCanceled:
			return false, ""
		default:
			return false, ""
		}
	}
	return true, ""
}

// JoinCount returns how many dependencies a gate job still needs to complete.
func (g *Graph) JoinCount(p model.Pipeline, id string) int {
	waiting := 0
	for _, depID := range g.deps[id] {
		dep, exists := p.Jobs[depID]
		if !exists {
			continue
		}
		if dep.State != model.JobSucceeded && dep.State != model.JobSkipped {
			waiting++
		}
	}
	return waiting
}

// DetectCycle reports the first dependency cycle found, if any.
func (g *Graph) DetectCycle() ([]string, bool) {
	state := make(map[string]int)
	var stack []string
	var visit func(string) ([]string, bool)
	visit = func(id string) ([]string, bool) {
		if state[id] == 2 {
			return nil, false
		}
		if state[id] == 1 {
			cycle := []string{id}
			for i := len(stack) - 1; i >= 0; i-- {
				cycle = append(cycle, stack[i])
				if stack[i] == id {
					break
				}
			}
			return cycle, true
		}
		state[id] = 1
		stack = append(stack, id)
		for _, dep := range g.deps[id] {
			if cycle, found := visit(dep); found {
				return cycle, true
			}
		}
		stack = stack[:len(stack)-1]
		state[id] = 2
		return nil, false
	}
	for _, id := range g.order {
		if cycle, found := visit(id); found {
			return cycle, true
		}
	}
	return nil, false
}

// Edges returns every dependency edge as a pair of job ids.
func (g *Graph) Edges() [][2]string {
	edges := make([][2]string, 0)
	for jobID, deps := range g.deps {
		for _, dep := range deps {
			edges = append(edges, [2]string{dep, jobID})
		}
	}
	return edges
}

// Ancestors returns the transitive closure of dependencies of a job.
func (g *Graph) Ancestors(id string) []string {
	seen := make(map[string]bool)
	result := make([]string, 0)
	var visit func(string)
	visit = func(jobID string) {
		for _, dep := range g.deps[jobID] {
			if seen[dep] {
				continue
			}
			seen[dep] = true
			result = append(result, dep)
			visit(dep)
		}
	}
	visit(id)
	return result
}

// Reachable reports whether one job transitively depends on another.
func (g *Graph) Reachable(from, to string) bool {
	for _, ancestor := range g.Ancestors(from) {
		if ancestor == to {
			return true
		}
	}
	return false
}
