package job

import (
	"errors"
	"time"
)

var (
	ErrJobNotFound   = errors.New("that job doesn't exist")
	ErrJobOldAttempt = errors.New("you lost this job, throw the result away")
	ErrNoPendingJobs = errors.New("no pending jobs in the store")
)

type State int

const (
	Pending State = iota
	Running
	Succeeded
	Failed
)

func (s State) String() string {
	switch s {
	case Pending:
		return "pending"
	case Running:
		return "running"
	case Succeeded:
		return "succeeded"
	case Failed:
		return "failed"
	default:
		return "unknown"
	}
}

type Job struct {
	RequestID       string
	Command         string
	Args            []string
	Timeout         time.Duration
	MaxAttempts     int
	ID              int
	State           State
	Attempt         int
	FinishedAttempt int
	WorkerID        string
	ExitCode        int
	Output          string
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
		return Job{}, ErrNoPendingJobs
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

	if attemptNo == job.FinishedAttempt && job.FinishedAttempt > 0 {
		return nil
	}

	if job.State != Running || job.Attempt != attemptNo {
		return ErrJobOldAttempt
	}

	job.Output = output
	job.ExitCode = exitCode
	job.FinishedAttempt = attemptNo

	if job.ExitCode == 0 {
		job.State = Succeeded
		s.jobs[jobID] = job

		return nil
	}

	s.jobs[jobID] = job
	s.retryOrFail(jobID, attemptNo)
	return nil
}

func (s *Store) Expire(jobID, attemptNo int) error {
	job, ok := s.jobs[jobID]

	if !ok {
		return ErrJobNotFound
	}

	if job.State != Running || job.Attempt != attemptNo {
		return ErrJobOldAttempt
	}

	s.retryOrFail(jobID, attemptNo)
	return nil
}

func (s *Store) retryOrFail(jobID, attemptNo int) {
	job := s.jobs[jobID]
	leftAttempts := job.MaxAttempts - attemptNo

	if leftAttempts > 0 {
		job.State = Pending
		job.WorkerID = ""
		s.jobs[jobID] = job
		s.queue = append(s.queue, jobID)
	} else {
		job.State = Failed
		s.jobs[jobID] = job
	}
}

func (s *Store) Get(jobID int) (Job, error) {
	job, ok := s.jobs[jobID]

	if !ok {
		return Job{}, ErrJobNotFound
	}

	return job, nil
}
