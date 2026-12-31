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
