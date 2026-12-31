package job

import "time"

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
