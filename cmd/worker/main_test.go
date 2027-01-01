package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/adedigbaoluwad1/aaro/api"
)

func TestRunJobEndings(t *testing.T) {
	tests := []struct {
		name       string
		command    string
		args       []string
		wantCode   int
		wantOutput string
	}{
		{"success", "echo", []string{"hello"}, 0, "hello\n"},
		{"bad exit keeps output", "sh", []string{"-c", "echo partial; exit 3"}, 3, "partial\n"},
		{"unknown command", "aaro-no-such-command", nil, -1, "not found"},
		{"timeout", "sleep", []string{"10"}, -1, "timed out after 1"},
		{"timeout of a script keeps output", "sh", []string{"-c", "echo start; sleep 10; echo end"}, -1, "start\n"},
		{"timeout of a script says so", "sh", []string{"-c", "echo start; sleep 10; echo end"}, -1, "timed out after 1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			start := time.Now()
			code, output := runJob(context.Background(), api.WorkResponse{Command: tt.command, Args: tt.args, TimeoutSeconds: 1})

			if code != tt.wantCode {
				t.Errorf("exit code = %d, want %d", code, tt.wantCode)
			}

			if !strings.Contains(output, tt.wantOutput) {
				t.Errorf("output = %q, want it to contain %q", output, tt.wantOutput)
			}

			if took := time.Since(start); took > 6*time.Second {
				t.Errorf("took %v, want the worker free soon after the 1 second timeout", took)
			}
		})
	}
}
