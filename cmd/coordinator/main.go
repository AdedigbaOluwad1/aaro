package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/adedigbaoluwad1/aaro/job"
)

type server struct {
	store  *job.Store
	nextID int
	mu     sync.Mutex
}

type submitRequest struct {
	RequestID string   `json:"request_id"`
	Command   string   `json:"command"`
	Args      []string `json:"args"`
}

type submitResponse struct {
	ID int `json:"id"`
}

type jobResponse struct {
	ID       int    `json:"id"`
	State    string `json:"state"`
	Attempt  int    `json:"attempt"`
	ExitCode int    `json:"exit_code"`
	Output   string `json:"output"`
}

type workRequest struct {
	WorkerID string `json:"worker_id"`
}

type workResponse struct {
	ID             int      `json:"id"`
	Attempt        int      `json:"attempt"`
	Command        string   `json:"command"`
	Args           []string `json:"args"`
	TimeoutSeconds int      `json:"timeout_seconds"`
}

type reportResultRequest struct {
	Attempt  int    `json:"attempt"`
	ExitCode *int   `json:"exit_code"`
	Output   string `json:"output"`
}

func (s *server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	var req submitRequest
	err := json.NewDecoder(r.Body).Decode(&req)

	if err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	if req.RequestID == "" {
		http.Error(w, "missing required field: request_id", http.StatusBadRequest)
		return
	}

	if req.Command == "" {
		http.Error(w, "missing required field: command", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	newJobID := s.store.Submit(s.nextID, req.RequestID, req.Command, req.Args, 60*time.Second, 3)
	s.nextID++
	s.mu.Unlock()

	resp := submitResponse{newJobID}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (s *server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))

	if err != nil {
		http.Error(w, "invalid job id. job id must be a number", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	j, err := s.store.Get(id)
	s.mu.Unlock()

	if errors.Is(err, job.ErrJobNotFound) {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	} else if err != nil {
		http.Error(w, "server error", http.StatusInternalServerError)
		log.Println(err)
		return
	}

	res := jobResponse{
		ID:       j.ID,
		State:    j.State.String(),
		Attempt:  j.Attempt,
		ExitCode: j.ExitCode,
		Output:   j.Output,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(res)
}

func (s *server) handleWork(w http.ResponseWriter, r *http.Request) {
	var req workRequest
	err := json.NewDecoder(r.Body).Decode(&req)

	if err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	if req.WorkerID == "" {
		http.Error(w, "required field empty: worker_id", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	j, err := s.store.Assign(req.WorkerID)
	s.mu.Unlock()

	if errors.Is(err, job.ErrNoPendingJobs) {
		w.WriteHeader(http.StatusNoContent)
		return
	} else if err != nil {
		log.Println(err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	res := workResponse{
		ID:             j.ID,
		Attempt:        j.Attempt,
		Command:        j.Command,
		Args:           j.Args,
		TimeoutSeconds: int(j.Timeout.Seconds()),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(res)
}

func (s *server) handleReportResult(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))

	if err != nil {
		http.Error(w, "invalid path param: id", http.StatusBadRequest)
		return
	}

	var req reportResultRequest
	err = json.NewDecoder(r.Body).Decode(&req)

	if err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	if req.Attempt < 1 {
		http.Error(w, "missing or wrong field: attempt", http.StatusBadRequest)
		return
	}

	if req.ExitCode == nil {
		http.Error(w, "missing required field: exit_code", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	err = s.store.Finish(id, req.Attempt, *req.ExitCode, req.Output)
	s.mu.Unlock()

	if errors.Is(err, job.ErrJobNotFound) {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	} else if errors.Is(err, job.ErrJobOldAttempt) {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	} else if err != nil {
		http.Error(w, "server error", http.StatusInternalServerError)
		log.Println(err)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintln(w, "ok")
}

func main() {
	srv := &server{
		store:  job.NewStore(),
		nextID: 1,
		mu:     sync.Mutex{},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", handleHealth)
	mux.HandleFunc("POST /jobs", srv.handleSubmit)
	mux.HandleFunc("GET /jobs/{id}", srv.handleGetJob)
	mux.HandleFunc("POST /work", srv.handleWork)
	mux.HandleFunc("POST /jobs/{id}/result", srv.handleReportResult)

	err := http.ListenAndServe("localhost:8080", mux)
	log.Fatal(err)
}
