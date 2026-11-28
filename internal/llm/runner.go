package llm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

// Runner executes prompts via any external CLI command reading the prompt from
// stdin and returning stdout.
type Runner struct {
	args []string
}

// NewRunner parses command into an executable and base arguments.
func NewRunner(command string) (*Runner, error) {
	fields := strings.Fields(command)
	if len(fields) == 0 {
		return nil, errors.New("runner command is empty")
	}
	return &Runner{args: fields}, nil
}

// Complete runs the configured CLI command with req.Prompt on stdin.
func (r *Runner) Complete(ctx context.Context, req Request) (Response, error) {
	args := make([]string, 0, len(r.args))
	for i := 0; i < len(r.args); i++ {
		a := r.args[i]
		if a == "--model" && i+1 < len(r.args) && r.args[i+1] == "{{model}}" && (req.Model == "" || req.Model == "agent") {
			i++
			continue
		}
		if strings.Contains(a, "{{model}}") {
			if req.Model == "" || req.Model == "agent" {
				continue
			}
			a = strings.ReplaceAll(a, "{{model}}", req.Model)
		}
		args = append(args, a)
	}

	prompt := req.Prompt
	if req.System != "" {
		prompt = req.System + "\n\n" + prompt
	}

	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Stdin = strings.NewReader(prompt)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = strings.TrimSpace(stdout.String())
		}
		return Response{}, fmt.Errorf("runner %s: %w: %s", args[0], err, msg)
	}

	text := strings.TrimSpace(stdout.String())
	return Response{
		Text:             text,
		PromptTokens:     EstimateTokens(prompt),
		CompletionTokens: EstimateTokens(text),
	}, nil
}
