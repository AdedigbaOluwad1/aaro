package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os/exec"
	"strconv"

	"github.com/adedigbaoluwad1/aaro/api"
)

const coordinatorURL = "http://localhost:8080"

func runJob(job api.WorkResponse) (int, string) {
	out, err := exec.Command(job.Command, job.Args...).CombinedOutput()

	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		return exitError.ExitCode(), string(out)
	}

	if err != nil {
		return -1, err.Error()
	}

	return 0, string(out)
}

func reportResult(job api.WorkResponse, exitCode int, output string) error {
	req := api.ResultRequest{Attempt: job.Attempt, ExitCode: &exitCode, Output: output}
	reqJson, err := json.Marshal(req)

	if err != nil {
		log.Fatal(err)
	}

	url := fmt.Sprintf("%s/jobs/%d/result", coordinatorURL, job.ID)
	res, err := http.Post(url, "application/json", bytes.NewReader(reqJson))

	if err != nil {
		log.Fatal(err)
	}
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusConflict {
		return errors.New(strconv.Itoa(res.StatusCode))
	} else if res.StatusCode == http.StatusConflict {
		log.Printf("job %d lost", job.ID)
	}
	return nil
}

func main() {
	body, err := json.Marshal(api.WorkRequest{WorkerID: "w1"})

	if err != nil {
		log.Fatal(err)
	}

	r, err := http.Post(coordinatorURL+"/work", "application/json", bytes.NewReader(body))

	if err != nil {
		log.Fatal(err)
	}
	defer r.Body.Close()

	if r.StatusCode == http.StatusNoContent {
		log.Println("no work")
		return
	}

	if r.StatusCode != http.StatusOK {
		log.Println(r.StatusCode)
		return
	}

	var res api.WorkResponse
	err = json.NewDecoder(r.Body).Decode(&res)

	if err != nil {
		log.Fatal("invalid JSON response")
	}

	if res.Command == "" {
		log.Fatal("empty command recieved")
	}

	log.Printf("%+v", res)
	exitCode, output := runJob(res)
	log.Printf("job ran and returned exit_code: %d, output: %q", exitCode, output)

	err = reportResult(res, exitCode, output)
	if err != nil {
		log.Println(err)
	}
}
