// Package artifact stores and validates the outputs produced by jobs so
// downstream stages can consume them.
package artifact

import (
	"errors"
	"sort"
	"sync"
	"time"
)

var (
	ErrMissing     = errors.New("artifact: missing")
	ErrUnavailable = errors.New("artifact: not yet uploaded")
)

// Artifact is one immutable output produced by a job.
type Artifact struct {
	ID         string
	PipelineID string
	JobID      string
	Name       string
	Size       int64
	Hash       string
	UploadedAt time.Time
}

// Store keeps the artifact index per pipeline.
type Store struct {
	mu        sync.Mutex
	artifacts map[string]Artifact
	byJob     map[string][]string
	byPipe    map[string][]string
}

// New creates an empty artifact store.
func New() *Store {
	return &Store{
		artifacts: make(map[string]Artifact),
		byJob:     make(map[string][]string),
		byPipe:    make(map[string][]string),
	}
}

// Upload registers a produced artifact.
func (s *Store) Upload(artifact Artifact) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if artifact.ID == "" || artifact.Name == "" {
		return errors.New("artifact: id and name required")
	}
	s.artifacts[artifact.ID] = artifact
	s.byJob[artifact.JobID] = append(s.byJob[artifact.JobID], artifact.ID)
	s.byPipe[artifact.PipelineID] = append(s.byPipe[artifact.PipelineID], artifact.ID)
	return nil
}

// ForJob lists every artifact produced by a job.
func (s *Store) ForJob(jobID string) []Artifact {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := s.byJob[jobID]
	result := make([]Artifact, 0, len(ids))
	for _, id := range ids {
		result = append(result, s.artifacts[id])
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// ForPipeline lists every artifact produced by a pipeline.
func (s *Store) ForPipeline(pipelineID string) []Artifact {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := s.byPipe[pipelineID]
	result := make([]Artifact, 0, len(ids))
	for _, id := range ids {
		result = append(result, s.artifacts[id])
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// Verify checks that every artifact of a job is present and non-empty.
func (s *Store) Verify(jobID string) error {
	list := s.ForJob(jobID)
	if len(list) == 0 {
		return ErrUnavailable
	}
	for _, artifact := range list {
		if artifact.Size <= 0 {
			return ErrMissing
		}
	}
	return nil
}

// Count returns the total number of stored artifacts.
func (s *Store) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.artifacts)
}
