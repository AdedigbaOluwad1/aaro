package job

import (
	"errors"
	"time"
)

type State int

const (
	Pending State = iota
	Running
	Succeeded
	Failed
)

type Job struct {
	RequestID   string
	Command     string
	Args        []string
	Timeout     time.Duration
	MaxAttempts int
	ID          int
	State       State
	Attempt     int
	WorkerID    string
	ExitCode    int
	Output      string
}

type Store struct {
	jobs       map[int]Job
	queue      []int
	requestIDs map[string]int
}

func NewStore() *Store {
	return &Store{
		jobs:       make(map[int]Job),
		queue:      nil,
		requestIDs: make(map[string]int),
	}
}

func (s *Store) Submit(jobID int, requestID, command string, args []string, timeout time.Duration, maxAttempts int) int {
	if existingID, ok := s.requestIDs[requestID]; ok {
		return existingID
	}

	newJob := Job{
		ID:          jobID,
		RequestID:   requestID,
		Command:     command,
		Args:        args,
		Timeout:     timeout,
		MaxAttempts: maxAttempts,
		State:       Pending,
	}

	s.jobs[newJob.ID] = newJob
	s.queue = append(s.queue, newJob.ID)
	s.requestIDs[newJob.RequestID] = newJob.ID

	return newJob.ID
}

func (s *Store) Assign(workerID string) (Job, error) {
	if len(s.queue) == 0 {
		return Job{}, errors.New("no pending jobs in the store")
	}

	jobID := s.queue[0]
	s.queue = s.queue[1:]

	job, ok := s.jobs[jobID]

	if !ok {
		return Job{}, errors.New("job not found in the store")
	}

	job.State = Running
	job.Attempt++
	job.WorkerID = workerID
	s.jobs[jobID] = job

	return job, nil
}
