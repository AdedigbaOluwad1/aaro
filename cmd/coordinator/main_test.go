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
	"time"

	"github.com/adedigbaoluwad1/aaro/api"
	"github.com/adedigbaoluwad1/aaro/job"
)

func submit(srv *server, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	srv.handleSubmit(w, httptest.NewRequest("POST", "/jobs", strings.NewReader(body)))
	return w
}

func TestSubmitRepeatedRequestGivesSameID(t *testing.T) {
	srv := newServer()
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
	srv := newServer()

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
	srv := newServer()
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
	srv := newServer()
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
	srv := newServer()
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
	srv := newServer()

	if w := getJob(srv, "99"); w.Code != http.StatusNotFound {
		t.Errorf("unknown job status = %d, want %d", w.Code, http.StatusNotFound)
	}

	if w := getJob(srv, "abc"); w.Code != http.StatusBadRequest {
		t.Errorf("non-number job status = %d, want %d", w.Code, http.StatusBadRequest)
	}
}

func TestGetJobWhileSubmitting(t *testing.T) {
	srv := newServer()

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
	srv := newServer()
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
	srv := newServer()

	w := askForWork(srv, `{"worker_id":"w1"}`)
	if w.Code != http.StatusNoContent {
		t.Errorf("status = %d, want %d", w.Code, http.StatusNoContent)
	}

	if w.Body.Len() != 0 {
		t.Errorf("body = %q, want it empty", w.Body.String())
	}
}

func TestWorkWithoutWorkerIDTakesNoJob(t *testing.T) {
	srv := newServer()
	submit(srv, `{"request_id":"abc","command":"echo"}`)

	if w := askForWork(srv, `{}`); w.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", w.Code, http.StatusBadRequest)
	}

	if w := askForWork(srv, `{"worker_id":"w1"}`); w.Code != http.StatusOK {
		t.Errorf("the job was gone after a refused request: status = %d, want %d", w.Code, http.StatusOK)
	}
}

func TestWorkManyWorkersAtOnce(t *testing.T) {
	srv := newServer()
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
			var resp api.WorkResponse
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

func report(srv *server, id, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/jobs/"+id+"/result", strings.NewReader(body))
	r.SetPathValue("id", id)
	srv.handleReportResult(w, r)
	return w
}

func TestReportResultStatuses(t *testing.T) {
	srv := newServer()
	submit(srv, `{"request_id":"abc","command":"echo"}`)
	askForWork(srv, `{"worker_id":"w1"}`)

	steps := []struct {
		name string
		id   string
		body string
		want int
	}{
		{"missing exit code", "1", `{"attempt":1,"output":"it crashed"}`, http.StatusBadRequest},
		{"missing attempt", "1", `{"exit_code":0}`, http.StatusBadRequest},
		{"broken JSON", "1", `{broken`, http.StatusBadRequest},
		{"ID is not a number", "abc", `{"attempt":1,"exit_code":0}`, http.StatusBadRequest},
		{"unknown job", "99", `{"attempt":1,"exit_code":0}`, http.StatusNotFound},
		{"wrong attempt", "1", `{"attempt":2,"exit_code":0}`, http.StatusConflict},
		{"good result", "1", `{"attempt":1,"exit_code":0,"output":"hello"}`, http.StatusOK},
		{"same result again", "1", `{"attempt":1,"exit_code":0,"output":"hello"}`, http.StatusOK},
	}

	for _, step := range steps {
		if w := report(srv, step.id, step.body); w.Code != step.want {
			t.Errorf("%s: status = %d, want %d", step.name, w.Code, step.want)
		}
	}

	want := `{"id":1,"state":"succeeded","attempt":1,"exit_code":0,"output":"hello"}`
	if got := strings.TrimSpace(getJob(srv, "1").Body.String()); got != want {
		t.Errorf("job after the result = %s, want %s", got, want)
	}
}

func TestReportResultFromOldWorker(t *testing.T) {
	srv := newServer()
	submit(srv, `{"request_id":"abc","command":"echo"}`)
	askForWork(srv, `{"worker_id":"w1"}`)

	if err := srv.store.Expire(1, 1); err != nil {
		t.Fatalf("Expire returned error: %v", err)
	}

	askForWork(srv, `{"worker_id":"w2"}`)

	if w := report(srv, "1", `{"attempt":1,"exit_code":0,"output":"late"}`); w.Code != http.StatusConflict {
		t.Errorf("late result status = %d, want %d", w.Code, http.StatusConflict)
	}

	if w := report(srv, "1", `{"attempt":2,"exit_code":0,"output":"hello"}`); w.Code != http.StatusOK {
		t.Errorf("current result status = %d, want %d", w.Code, http.StatusOK)
	}
}

func TestSubmitTimeout(t *testing.T) {
	tests := []struct {
		name string
		body string
		want time.Duration
	}{
		{"chosen by the client", `{"request_id":"a","command":"echo","timeout_seconds":2}`, 2 * time.Second},
		{"not sent", `{"request_id":"a","command":"echo"}`, 60 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := newServer()
			submit(srv, tt.body)

			got, err := srv.store.Get(1)
			if err != nil {
				t.Fatalf("Get returned error: %v", err)
			}

			if got.Timeout != tt.want {
				t.Errorf("timeout = %v, want %v", got.Timeout, tt.want)
			}
		})
	}
}

func TestSubmitNegativeTimeoutCreatesNoJob(t *testing.T) {
	srv := newServer()

	if w := submit(srv, `{"request_id":"a","command":"echo","timeout_seconds":-5}`); w.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", w.Code, http.StatusBadRequest)
	}

	if _, err := srv.store.Get(1); err == nil {
		t.Errorf("a refused request created a job")
	}
}

func TestNoLeaseWithoutAJob(t *testing.T) {
	srv := newServer()
	askForWork(srv, `{"worker_id":"w1"}`)

	if l := len(srv.leases); l != 0 {
		t.Errorf("leases after an empty queue = %d, want %d", l, 0)
	}
}

func TestLeaseRemovedWhenJobFinishes(t *testing.T) {
	srv := newServer()
	submit(srv, `{"request_id":"abc","command":"echo"}`)
	askForWork(srv, `{"worker_id":"w1"}`)

	if got := srv.leases[1].attemptNo; got != 1 {
		t.Fatalf("lease attempt = %d, want %d", got, 1)
	}

	report(srv, "1", `{"attempt":1,"exit_code":0}`)

	if l := len(srv.leases); l != 0 {
		t.Errorf("leases after the job finished = %d, want %d", l, 0)
	}
}

func TestLeaseSurvivesRepeatedOldResult(t *testing.T) {
	srv := newServer()
	submit(srv, `{"request_id":"abc","command":"echo"}`)
	askForWork(srv, `{"worker_id":"a"}`)
	report(srv, "1", `{"attempt":1,"exit_code":1}`)
	askForWork(srv, `{"worker_id":"b"}`)

	if w := report(srv, "1", `{"attempt":1,"exit_code":1}`); w.Code != http.StatusOK {
		t.Errorf("repeated result status = %d, want %d", w.Code, http.StatusOK)
	}

	if got := srv.leases[1].attemptNo; got != 2 {
		t.Errorf("lease attempt after the repeat = %d, want %d", got, 2)
	}
}

func TestExpireLeases(t *testing.T) {
	srv := newServer()
	submit(srv, `{"request_id":"abc","command":"echo"}`)
	askForWork(srv, `{"worker_id":"w1"}`)

	srv.expireLeases(time.Now().Add(10 * time.Second))

	if j, _ := srv.store.Get(1); j.State != job.Running {
		t.Errorf("state after 10 seconds = %v, want %v", j.State, job.Running)
	}

	srv.expireLeases(time.Now().Add(16 * time.Second))

	if j, _ := srv.store.Get(1); j.State != job.Pending {
		t.Errorf("state after 16 seconds = %v, want %v", j.State, job.Pending)
	}

	if l := len(srv.leases); l != 0 {
		t.Errorf("leases after expiry = %d, want %d", l, 0)
	}

	if w := report(srv, "1", `{"attempt":1,"exit_code":0}`); w.Code != http.StatusConflict {
		t.Errorf("late result status = %d, want %d", w.Code, http.StatusConflict)
	}
}

func TestExpireLeasesWhileServing(t *testing.T) {
	srv := newServer()

	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			submit(srv, fmt.Sprintf(`{"request_id":"r%d","command":"echo"}`, i))
			askForWork(srv, `{"worker_id":"w1"}`)
		}()
		go func() {
			defer wg.Done()
			srv.expireLeases(time.Now().Add(16 * time.Second))
		}()
	}
	wg.Wait()
}

func sendHeartbeat(srv *server, id, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/jobs/"+id+"/heartbeat", strings.NewReader(body))
	r.SetPathValue("id", id)
	srv.handleHeartbeat(w, r)
	return w
}

func TestHeartbeat(t *testing.T) {
	tests := []struct {
		name      string
		leaseLeft time.Duration
		id        string
		body      string
		want      int
		renewed   bool
	}{
		{"current attempt", 2 * time.Second, "1", `{"attempt":1}`, http.StatusOK, true},
		{"wrong attempt", 2 * time.Second, "1", `{"attempt":2}`, http.StatusConflict, false},
		{"lease already ran out", -time.Millisecond, "1", `{"attempt":1}`, http.StatusConflict, false},
		{"unknown job", 2 * time.Second, "99", `{"attempt":1}`, http.StatusConflict, false},
		{"missing attempt", 2 * time.Second, "1", `{}`, http.StatusBadRequest, false},
		{"broken JSON", 2 * time.Second, "1", `{broken`, http.StatusBadRequest, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := newServer()
			submit(srv, `{"request_id":"abc","command":"echo"}`)
			askForWork(srv, `{"worker_id":"w1"}`)
			srv.leases[1] = lease{attemptNo: 1, expiresAt: time.Now().Add(tt.leaseLeft)}

			if w := sendHeartbeat(srv, tt.id, tt.body); w.Code != tt.want {
				t.Errorf("status = %d, want %d", w.Code, tt.want)
			}

			if renewed := time.Until(srv.leases[1].expiresAt) > 10*time.Second; renewed != tt.renewed {
				t.Errorf("lease renewed = %t, want %t", renewed, tt.renewed)
			}
		})
	}
}
