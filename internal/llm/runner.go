package llm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

// Runner executes prompts via an external agent CLI (e.g. pi, claude, codex)
// reading the prompt from stdin and returning stdout.
type Runner struct {
	args []string
}

// NewAgentRunner builds a Runner for a known agent preset ("pi", "claude",
// "codex", "opencode") or falls back to parsing a custom command string.
func NewAgentRunner(agentOrCmd string) (*Runner, error) {
	switch strings.ToLower(strings.TrimSpace(agentOrCmd)) {
	case "pi":
		return &Runner{args: []string{"pi", "-p", "--no-session", "--no-tools", "-ne", "-ns", "-np", "--no-themes", "-nc", "--model", "{{model}}"}}, nil
	case "claude":
		return &Runner{args: []string{"claude", "-p", "--model", "{{model}}"}}, nil
	case "codex":
		return &Runner{args: []string{"codex", "exec", "--model", "{{model}}"}}, nil
	case "opencode":
		return &Runner{args: []string{"opencode", "run", "--model", "{{model}}"}}, nil
	default:
		return NewRunner(agentOrCmd)
	}
}

// DetectAgent returns the first supported agent CLI found in PATH, or "".
func DetectAgent() string {
	for _, name := range []string{"pi", "claude", "codex", "opencode"} {
		if _, err := exec.LookPath(name); err == nil {
			return name
		}
	}
	return ""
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
