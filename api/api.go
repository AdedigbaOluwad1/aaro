package api

type WorkRequest struct {
	WorkerID string `json:"worker_id"`
}

type WorkResponse struct {
	ID             int      `json:"id"`
	Attempt        int      `json:"attempt"`
	Command        string   `json:"command"`
	Args           []string `json:"args"`
	TimeoutSeconds int      `json:"timeout_seconds"`
}

type ResultRequest struct {
	Attempt  int    `json:"attempt"`
	ExitCode *int   `json:"exit_code"`
	Output   string `json:"output"`
}

type HeartbeatRequest struct {
	Attempt int `json:"attempt"`
}
