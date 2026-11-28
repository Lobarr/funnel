package llm

import (
	"context"
	"errors"
	"testing"
)

func TestRunnerComplete(t *testing.T) {
	r, err := NewRunner("cat")
	if err != nil {
		t.Fatalf("NewRunner() error = %v", err)
	}
	resp, err := r.Complete(context.Background(), Request{Prompt: "hello world"})
	if err != nil {
		t.Fatalf("Complete() error = %v", err)
	}
	if resp.Text != "hello world" {
		t.Fatalf("Text = %q, want 'hello world'", resp.Text)
	}

	failRunner, _ := NewRunner("false")
	_, err = failRunner.Complete(context.Background(), Request{Prompt: "x"})
	var runErr *RunnerError
	if !errors.As(err, &runErr) {
		t.Fatalf("expected RunnerError, got %v", err)
	}
	if IsRetryable(err) {
		t.Fatalf("IsRetryable(RunnerError) = true, want false")
	}
}
