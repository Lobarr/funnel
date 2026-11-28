package llm

import (
	"context"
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

	piRunner, err := NewAgentRunner("pi")
	if err != nil || len(piRunner.args) == 0 || piRunner.args[0] != "pi" {
		t.Fatalf("NewAgentRunner(pi) = %+v, err=%v", piRunner, err)
	}
}
