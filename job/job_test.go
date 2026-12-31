package job

import (
	"testing"
	"time"
)

func TestJobStates(t *testing.T) {
	var j State

	if j != Pending {
		t.Fatalf("%d corresponds to the wrong state, expects PENDING", j)
	}
}

func TestSubmitNewJob(t *testing.T) {
	s := NewStore()
	newJobID := s.Submit(1, "abc", "npm", []string{}, 2*time.Second, 2)

	if newJobID != 1 {
		t.Errorf("Submit() returned %d, expected %d", newJobID, 1)
	}

	if _, ok := s.jobs[newJobID]; !ok {
		t.Errorf("the job 1 isn't in the store")
	}

	if newJob := s.jobs[newJobID]; newJob.State != Pending {
		t.Errorf("job state returned %d, expected %d", newJob.State, Pending)
	}

	if l := len(s.queue); l != 1 {
		t.Fatalf("expected queue length %d, got %d", 1, l)
	}

	if j := s.queue[0]; j != 1 {
		t.Errorf("expected first ID in queue %d, got %d", 1, j)
	}
}

func TestSubmitRepeatedRequest(t *testing.T) {
	s := NewStore()
	s.Submit(1, "abc", "npm run dev", []string{}, 2*time.Second, 2)
	repeatedJobID := s.Submit(2, "abc", "npm", []string{}, 2*time.Second, 2)

	if repeatedJobID != 1 {
		t.Errorf("Submit() expected %d, got %d", 1, repeatedJobID)
	}

	if l := len(s.jobs); l != 1 {
		t.Errorf("expected length of jobs in store %d, got %d", 1, l)
	}

	if l := len(s.queue); l != 1 {
		t.Errorf("expected length of queue %d, got %d", 1, l)
	}

}
