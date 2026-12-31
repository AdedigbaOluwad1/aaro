package main

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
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
