package job

import (
	"errors"
	"time"
)

var (
	ErrJobNotFound   = errors.New("that job doesn't exist")
	ErrJobOldAttempt = errors.New("you lost this job, throw the result away")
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
		return Job{}, ErrJobNotFound
	}

	job.State = Running
	job.Attempt++
	job.WorkerID = workerID
	s.jobs[jobID] = job

	return job, nil
}

func (s *Store) Finish(jobID, attemptNo, exitCode int, output string) error {
	job, ok := s.jobs[jobID]

	if !ok {
		return ErrJobNotFound
	}

	if job.State != Running || job.Attempt != attemptNo {
		return ErrJobOldAttempt
	}

	job.Output = output
	job.ExitCode = exitCode

	if job.ExitCode == 0 {
		job.State = Succeeded
		s.jobs[jobID] = job

		return nil
	}

	leftAttempts := job.MaxAttempts - attemptNo

	if leftAttempts > 0 {
		job.State = Pending
		job.WorkerID = ""
		s.jobs[jobID] = job
		s.queue = append(s.queue, job.ID)

		return nil
	}

	job.State = Failed
	s.jobs[jobID] = job
	return nil
}
