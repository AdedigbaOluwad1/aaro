package job

import (
	"errors"
	"reflect"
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
	s.Submit(1, "abc", "npm", []string{}, 2*time.Second, 2)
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

func TestAssignFirstJob(t *testing.T) {
	s := NewStore()
	s.Submit(1, "abc", "npm", []string{}, 2*time.Second, 2)
	s.Submit(2, "xyz", "npm", []string{}, 2*time.Second, 2)
	assignedJob, err := s.Assign("w1")

	if err != nil {
		t.Fatalf("Assign() failed %q", err.Error())
	}

	if id := assignedJob.ID; id != 1 {
		t.Errorf("Assign(): wrong assigned job ID. expected %d, got %d", 1, id)
	}

	assignedJob = s.jobs[1]

	if st := assignedJob.State; st != Running {
		t.Errorf("Assign(): wrong assigned job State. expected %d, got %d", Running, st)
	}

	if w := assignedJob.WorkerID; w != "w1" {
		t.Errorf("Assign(): wrong assigned job worker. expected %q, got %q", "w1", w)
	}

	q := s.queue

	if l := len(q); l != 1 {
		t.Fatalf("wrong store queue length. expected %d, got %d", 1, l)
	}
}

func TestFinishOldAttempt(t *testing.T) {
	s := NewStore()
	s.Submit(1, "abc", "npm", []string{}, 2*time.Second, 2)
	s.Assign("w1")
	s.Expire(1, 1)
	s.Assign("w2")

	if err := s.Finish(1, 1, 0, ""); !errors.Is(err, ErrJobOldAttempt) {
		t.Errorf("Finish for an old attempt returned %v, want %v", err, ErrJobOldAttempt)
	}

	job := s.jobs[1]

	if job.State != Running {
		t.Errorf("job state = %d, want %d", job.State, Running)
	}

	if job.Attempt != 2 {
		t.Errorf("job attempt = %d, want %d", job.Attempt, 2)
	}
}

func TestFinishRepeatedResult(t *testing.T) {
	s := NewStore()
	s.Submit(1, "abc", "npm", []string{}, 2*time.Second, 2)
	s.Assign("w1")

	if err := s.Finish(1, 1, 1, "boom"); err != nil {
		t.Fatalf("first Finish returned error: %v", err)
	}

	if err := s.Finish(1, 1, 1, "boom"); err != nil {
		t.Errorf("repeated Finish returned error: %v", err)
	}

	if out := s.jobs[1].Output; out != "boom" {
		t.Errorf("job output = %q, want %q", out, "boom")
	}

	if l := len(s.queue); l != 1 {
		t.Errorf("queue length = %d, want %d", l, 1)
	}
}

func TestFinishAfterLastAttemptExpired(t *testing.T) {
	s := NewStore()
	s.Submit(1, "abc", "npm", []string{}, 2*time.Second, 1)
	s.Assign("w1")
	s.Expire(1, 1)

	if err := s.Finish(1, 1, 0, ""); !errors.Is(err, ErrJobOldAttempt) {
		t.Errorf("Finish after the last attempt expired returned %v, want %v", err, ErrJobOldAttempt)
	}

	if st := s.jobs[1].State; st != Failed {
		t.Errorf("job state = %d, want %d", st, Failed)
	}
}

func TestExpireRefusesLateResult(t *testing.T) {
	s := NewStore()
	s.Submit(1, "abc", "npm", []string{}, 2*time.Second, 2)
	s.Assign("w1")

	if err := s.Expire(1, 1); err != nil {
		t.Fatalf("Expire(1, 1) returned error: %v", err)
	}

	if st := s.jobs[1].State; st != Pending {
		t.Errorf("job state after Expire = %d, want %d", st, Pending)
	}

	if l := len(s.queue); l != 1 {
		t.Errorf("queue length after Expire = %d, want %d", l, 1)
	}

	if err := s.Finish(1, 1, 0, ""); !errors.Is(err, ErrJobOldAttempt) {
		t.Errorf("late Finish returned %v, want %v", err, ErrJobOldAttempt)
	}
}

func TestFinishWithoutAttempt(t *testing.T) {
	s := NewStore()
	s.Submit(1, "abc", "npm", []string{}, 2*time.Second, 2)

	if err := s.Finish(1, 0, 0, ""); !errors.Is(err, ErrJobOldAttempt) {
		t.Errorf("Finish with attempt 0 returned %v, want %v", err, ErrJobOldAttempt)
	}
}

func TestSameEntriesGiveSameStore(t *testing.T) {
	apply := func() *Store {
		s := NewStore()
		s.Submit(1, "a", "echo", []string{"one"}, time.Second, 2)
		s.Submit(2, "b", "echo", []string{"two"}, time.Second, 1)
		s.Submit(3, "c", "echo", []string{"three"}, time.Second, 3)
		s.Submit(4, "a", "echo", []string{"one"}, time.Second, 2)
		s.Assign("w1")
		s.Assign("w2")
		s.Finish(1, 1, 1, "boom")
		s.Expire(2, 1)
		s.Assign("w3")
		s.Finish(3, 1, 0, "three")
		s.Finish(2, 1, 0, "late")
		s.Assign("w1")
		return s
	}

	want := apply()

	for i := 0; i < 100; i++ {
		if got := apply(); !reflect.DeepEqual(got, want) {
			t.Fatalf("run %d gave a different store:\ngot  %+v\nwant %+v", i, got, want)
		}
	}
}
