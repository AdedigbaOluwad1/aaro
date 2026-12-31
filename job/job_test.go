package job

import "testing"

func TestSilly(t *testing.T) {
	_, err := sillyJob("")
	if err == nil {
		t.Errorf("sillyJob(%q) returned no error, want one", "")
	}
}
