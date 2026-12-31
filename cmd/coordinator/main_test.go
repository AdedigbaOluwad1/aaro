package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/adedigbaoluwad1/aaro/job"
)

func submit(srv *server, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	srv.handleSubmit(w, httptest.NewRequest("POST", "/jobs", strings.NewReader(body)))
	return w
}

func TestSubmitRepeatedRequestGivesSameID(t *testing.T) {
	srv := &server{store: job.NewStore(), nextID: 1}
	body := `{"request_id":"abc","command":"echo","args":["hello"]}`

	first := submit(srv, body)
	second := submit(srv, body)

	if first.Code != http.StatusOK {
		t.Fatalf("first submit status = %d, want %d", first.Code, http.StatusOK)
	}

	if first.Body.String() != second.Body.String() {
		t.Errorf("repeated submit answered %q, want %q", second.Body.String(), first.Body.String())
	}
}

func TestSubmitRefusedRequestCreatesNoJob(t *testing.T) {
	srv := &server{store: job.NewStore(), nextID: 1}

	for _, body := range []string{`{}`, `{"request_id":"q"}`, `{"command":"echo"}`, `{broken`} {
		if w := submit(srv, body); w.Code != http.StatusBadRequest {
			t.Errorf("submit %s status = %d, want %d", body, w.Code, http.StatusBadRequest)
		}
	}

	if _, err := srv.store.Assign("w1"); err == nil {
		t.Errorf("a refused request created a job")
	}
}

func TestSubmitKeepsArgs(t *testing.T) {
	srv := &server{store: job.NewStore(), nextID: 1}
	submit(srv, `{"request_id":"abc","command":"echo","args":["hello"]}`)

	got, err := srv.store.Assign("w1")
	if err != nil {
		t.Fatalf("Assign returned error: %v", err)
	}

	if want := []string{"hello"}; !reflect.DeepEqual(got.Args, want) {
		t.Errorf("job args = %q, want %q", got.Args, want)
	}
}

func TestSubmitManyAtOnce(t *testing.T) {
	srv := &server{store: job.NewStore(), nextID: 1}
	const clients = 100
	ids := make([]int, clients)

	var wg sync.WaitGroup
	for i := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := submit(srv, fmt.Sprintf(`{"request_id":"r%d","command":"echo"}`, i))
			var resp submitResponse
			if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
				t.Errorf("client %d got an unreadable answer: %v", i, err)
				return
			}
			ids[i] = resp.ID
		}()
	}
	wg.Wait()

	seen := make(map[int]bool)
	for i, id := range ids {
		if seen[id] {
			t.Errorf("client %d got ID %d, which another client already has", i, id)
		}
		seen[id] = true
	}
}

func getJob(srv *server, id string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/jobs/"+id, nil)
	r.SetPathValue("id", id)
	srv.handleGetJob(w, r)
	return w
}

func TestGetJob(t *testing.T) {
	srv := &server{store: job.NewStore(), nextID: 1}
	submit(srv, `{"request_id":"abc","command":"echo"}`)

	w := getJob(srv, "1")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusOK)
	}

	want := `{"id":1,"state":"pending","attempt":0,"exit_code":0,"output":""}`
	if got := strings.TrimSpace(w.Body.String()); got != want {
		t.Errorf("body = %s, want %s", got, want)
	}
}

func TestGetJobRefusesBadIDs(t *testing.T) {
	srv := &server{store: job.NewStore(), nextID: 1}

	if w := getJob(srv, "99"); w.Code != http.StatusNotFound {
		t.Errorf("unknown job status = %d, want %d", w.Code, http.StatusNotFound)
	}

	if w := getJob(srv, "abc"); w.Code != http.StatusBadRequest {
		t.Errorf("non-number job status = %d, want %d", w.Code, http.StatusBadRequest)
	}
}

func TestGetJobWhileSubmitting(t *testing.T) {
	srv := &server{store: job.NewStore(), nextID: 1}

	var wg sync.WaitGroup
	for i := range 100 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			submit(srv, fmt.Sprintf(`{"request_id":"r%d","command":"echo"}`, i))
		}()
		go func() {
			defer wg.Done()
			getJob(srv, "1")
		}()
	}
	wg.Wait()
}

func askForWork(srv *server, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	srv.handleWork(w, httptest.NewRequest("POST", "/work", strings.NewReader(body)))
	return w
}

func TestWorkHandsOutJob(t *testing.T) {
	srv := &server{store: job.NewStore(), nextID: 1}
	submit(srv, `{"request_id":"abc","command":"echo","args":["hello"]}`)

	w := askForWork(srv, `{"worker_id":"w1"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusOK)
	}

	want := `{"id":1,"attempt":1,"command":"echo","args":["hello"],"timeout_seconds":60}`
	if got := strings.TrimSpace(w.Body.String()); got != want {
		t.Errorf("body = %s, want %s", got, want)
	}
}

func TestWorkWithNothingToDo(t *testing.T) {
	srv := &server{store: job.NewStore(), nextID: 1}

	w := askForWork(srv, `{"worker_id":"w1"}`)
	if w.Code != http.StatusNoContent {
		t.Errorf("status = %d, want %d", w.Code, http.StatusNoContent)
	}

	if w.Body.Len() != 0 {
		t.Errorf("body = %q, want it empty", w.Body.String())
	}
}

func TestWorkWithoutWorkerIDTakesNoJob(t *testing.T) {
	srv := &server{store: job.NewStore(), nextID: 1}
	submit(srv, `{"request_id":"abc","command":"echo"}`)

	if w := askForWork(srv, `{}`); w.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", w.Code, http.StatusBadRequest)
	}

	if w := askForWork(srv, `{"worker_id":"w1"}`); w.Code != http.StatusOK {
		t.Errorf("the job was gone after a refused request: status = %d, want %d", w.Code, http.StatusOK)
	}
}

func TestWorkManyWorkersAtOnce(t *testing.T) {
	srv := &server{store: job.NewStore(), nextID: 1}
	const workers = 50
	for i := range workers {
		submit(srv, fmt.Sprintf(`{"request_id":"r%d","command":"echo"}`, i))
	}

	ids := make([]int, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := askForWork(srv, fmt.Sprintf(`{"worker_id":"w%d"}`, i))
			var resp workResponse
			if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
				t.Errorf("worker %d got an unreadable answer: %v", i, err)
				return
			}
			ids[i] = resp.ID
		}()
	}
	wg.Wait()

	seen := make(map[int]bool)
	for i, id := range ids {
		if seen[id] {
			t.Errorf("worker %d got job %d, which another worker already has", i, id)
		}
		seen[id] = true
	}
}
