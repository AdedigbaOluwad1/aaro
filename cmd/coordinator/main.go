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

	"github.com/adedigbaoluwad1/aaro/api"
	"github.com/adedigbaoluwad1/aaro/job"
)

const leaseTime = 15

type lease struct {
	attemptNo int
	expiresAt time.Time
}

type server struct {
	store  *job.Store
	nextID int
	mu     sync.Mutex
	leases map[int]lease
}

type submitRequest struct {
	RequestID      string   `json:"request_id"`
	Command        string   `json:"command"`
	Args           []string `json:"args"`
	TimeoutSeconds int      `json:"timeout_seconds"`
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

func newServer() *server {
	return &server{
		store:  job.NewStore(),
		nextID: 1,
		mu:     sync.Mutex{},
		leases: make(map[int]lease),
	}
}

func (s *server) expireLeases(t time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i, l := range s.leases {
		if t.After(l.expiresAt) {
			err := s.store.Expire(i, l.attemptNo)
			if err != nil {
				log.Println(err)
			}

			delete(s.leases, i)
		}
	}
}

func (s *server) watchLeases() {
	for {
		time.Sleep(time.Second)
		s.expireLeases(time.Now())
	}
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

	if req.TimeoutSeconds == 0 {
		req.TimeoutSeconds = 60
	}

	if req.TimeoutSeconds < 0 {
		http.Error(w, "timeout_seconds cannot be negative", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	newJobID := s.store.Submit(s.nextID, req.RequestID, req.Command, req.Args, time.Duration(req.TimeoutSeconds)*time.Second, 3)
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
	var req api.WorkRequest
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

	if err == nil {
		s.leases[j.ID] = lease{j.Attempt, time.Now().Add(leaseTime * time.Second)}
	}
	s.mu.Unlock()

	if errors.Is(err, job.ErrNoPendingJobs) {
		w.WriteHeader(http.StatusNoContent)
		return
	} else if err != nil {
		log.Println(err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	res := api.WorkResponse{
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

	var req api.ResultRequest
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

	if err == nil && req.Attempt == s.leases[id].attemptNo {
		delete(s.leases, id)
	}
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

func (s *server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))

	if err != nil {
		http.Error(w, "invalid path param: id", http.StatusBadRequest)
		return
	}

	var req api.HeartbeatRequest
	err = json.NewDecoder(r.Body).Decode(&req)

	if err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	if req.Attempt < 1 {
		http.Error(w, "invalid or missing required field: attempt", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	l, ok := s.leases[id]

	if ok && l.attemptNo == req.Attempt && !time.Now().After(l.expiresAt) {
		s.leases[id] = lease{l.attemptNo, time.Now().Add(leaseTime * time.Second)}
		w.WriteHeader(http.StatusOK)
		return
	}

	w.WriteHeader(http.StatusConflict)
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintln(w, "ok")
}

func main() {
	srv := newServer()
	go srv.watchLeases()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", handleHealth)
	mux.HandleFunc("POST /jobs", srv.handleSubmit)
	mux.HandleFunc("GET /jobs/{id}", srv.handleGetJob)
	mux.HandleFunc("POST /work", srv.handleWork)
	mux.HandleFunc("POST /jobs/{id}/result", srv.handleReportResult)
	mux.HandleFunc("POST /jobs/{id}/heartbeat", srv.handleHeartbeat)

	err := http.ListenAndServe("localhost:8080", mux)
	log.Fatal(err)
}
