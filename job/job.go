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
	requestIDS map[string]int
}

func New() *Store {
	return &Store{
		jobs:       make(map[int]Job),
		queue:      nil,
		requestIDS: make(map[string]int),
	}
}
