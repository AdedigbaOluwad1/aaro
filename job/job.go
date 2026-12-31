package job

import (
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
