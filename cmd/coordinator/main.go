package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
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
	err := http.ListenAndServe("localhost:8080", mux)
	log.Fatal(err)
}
