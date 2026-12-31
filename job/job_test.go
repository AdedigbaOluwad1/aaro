package job

import "testing"

func TestJobStates(t *testing.T) {
	var j State

	if j != Pending {
		t.Fatalf("%d corresponds to the wrong state, expects PENDING", j)
	}
}
