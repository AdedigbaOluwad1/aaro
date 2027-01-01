package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os/exec"
	"time"

	"github.com/adedigbaoluwad1/aaro/api"
)

const coordinatorURL = "http://localhost:8080"

func newClient(timeout int) *http.Client {
	return &http.Client{Timeout: time.Duration(timeout) * time.Second}
}

func runJob(c context.Context, job api.WorkResponse) (int, string) {
	ctx, cancel := context.WithTimeout(c, time.Duration(job.TimeoutSeconds)*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, job.Command, job.Args...)
	cmd.WaitDelay = time.Second

	out, err := cmd.CombinedOutput()
	var exitError *exec.ExitError

	switch {
	case err == nil:
		return 0, string(out)
	case errors.Is(ctx.Err(), context.Canceled):
		return -1, fmt.Sprintf("job %d was lost", job.ID)
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return -1, fmt.Sprintf("%s\n timed out after %d secs", string(out), job.TimeoutSeconds)
	case errors.As(err, &exitError):
		return exitError.ExitCode(), string(out)
	default:
		return -1, err.Error()
	}
}

func reportResult(job api.WorkResponse, exitCode int, output string) error {
	req := api.ResultRequest{Attempt: job.Attempt, ExitCode: &exitCode, Output: output}
	reqJson, err := json.Marshal(req)

	if err != nil {
		return err
	}

	url := fmt.Sprintf("%s/jobs/%d/result", coordinatorURL, job.ID)
	res, err := newClient(10).Post(url, "application/json", bytes.NewReader(reqJson))

	if err != nil {
		return err
	}
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusConflict {
		return fmt.Errorf("job with id %d failed with status %d", job.ID, res.StatusCode)
	} else if res.StatusCode == http.StatusConflict {
		log.Printf("job %d lost", job.ID)
	}
	return nil
}

func askForWork() (api.WorkResponse, bool, error) {
	body, err := json.Marshal(api.WorkRequest{WorkerID: "w1"})

	if err != nil {
		return api.WorkResponse{}, false, err
	}

	r, err := newClient(10).Post(coordinatorURL+"/work", "application/json", bytes.NewReader(body))

	if err != nil {
		return api.WorkResponse{}, false, err
	}
	defer r.Body.Close()

	if r.StatusCode == http.StatusNoContent {
		return api.WorkResponse{}, false, nil
	}

	if r.StatusCode != http.StatusOK {
		return api.WorkResponse{}, false, fmt.Errorf("asking for work: status %d", r.StatusCode)
	}

	var res api.WorkResponse
	err = json.NewDecoder(r.Body).Decode(&res)

	if err != nil {
		return api.WorkResponse{}, false, fmt.Errorf("reading the job: %w", err)
	}

	if res.Command == "" {
		return api.WorkResponse{}, false, errors.New("empty command received")
	}

	return res, true, nil
}

func sendHeartbeat(j api.WorkResponse) (bool, error) {
	body, err := json.Marshal(api.HeartbeatRequest{Attempt: j.Attempt})

	if err != nil {
		return false, err
	}

	r, err := newClient(3).Post(fmt.Sprintf("%s/jobs/%d/heartbeat", coordinatorURL, j.ID), "application/json", bytes.NewReader(body))

	if err != nil {
		return false, err
	}
	defer r.Body.Close()

	if r.StatusCode != http.StatusOK {
		return r.StatusCode == http.StatusConflict, fmt.Errorf("send heartbeat failed with status: %d for job %d", r.StatusCode, j.ID)
	}

	return false, nil
}

func keepAlive(j api.WorkResponse, quit <-chan bool, cancel context.CancelFunc, l time.Time) {
	lastSuccessfulHeartbeat := l

	for {
		select {
		case <-quit:
			return
		case <-time.After(5 * time.Second):
			lastSuccessfulHeartbeat = time.Now()
			isConflict, err := sendHeartbeat(j)

			if err != nil {
				log.Println(err)
			}

			if isConflict || err != nil && time.Since(l) > time.Second*15 {
				cancel()
				return
			}

			if err == nil {
				l = lastSuccessfulHeartbeat
			}
		}
	}
}

func main() {
	for {
		lastSuccessfulHeartbeat := time.Now()
		job, found, err := askForWork()

		if err != nil {
			log.Println(err)
			time.Sleep(time.Second)
			continue
		}

		if !found {
			time.Sleep(time.Second)
			continue
		}

		ctx, cancel := context.WithCancel(context.Background())
		quit := make(chan bool)
		go keepAlive(job, quit, cancel, lastSuccessfulHeartbeat)

		exitCode, output := runJob(ctx, job)
		log.Printf("job ran and returned exit_code: %d, output: %q", exitCode, output)

		close(quit)
		cancel()

		err = reportResult(job, exitCode, output)

		if err != nil {
			log.Println(err)
		}
	}
}
