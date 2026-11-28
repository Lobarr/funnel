package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Lobarr/funnel/internal/llm"
	"github.com/Lobarr/funnel/internal/shard"
)

type mockCompleter struct {
	fn    func(ctx context.Context, req llm.Request) (llm.Response, error)
	calls atomic.Int64
}

func (m *mockCompleter) Complete(ctx context.Context, req llm.Request) (llm.Response, error) {
	m.calls.Add(1)
	return m.fn(ctx, req)
}

func TestEngineMapReduceAndTreeReduce(t *testing.T) {
	mock := &mockCompleter{
		fn: func(_ context.Context, req llm.Request) (llm.Response, error) {
			if strings.Contains(req.Prompt, "Shard Results:") {
				return llm.Response{
					Text:             "SYNTHESIS:" + fmt.Sprintf("%d", len(req.Prompt)),
					PromptTokens:     50,
					CompletionTokens: 10,
				}, nil
			}
			return llm.Response{
				Text:             strings.Repeat("x", 120), // ~30 tokens per shard
				PromptTokens:     20,
				CompletionTokens: 30,
			}, nil
		},
	}

	eng := New(mock)
	var items []shard.Item
	for i := 0; i < 6; i++ {
		items = append(items, shard.Item{Index: i, Label: fmt.Sprintf("f%d.go", i), Content: "code"})
	}

	res, err := eng.MapReduce(context.Background(), items, Options{
		MapPrompt:       "Analyze {{label}}: {{item}}",
		ReducePrompt:    "Combine all findings.",
		MapModel:        "z-ai/glm-5.3-flash",
		Concurrency:     3,
		MaxReduceTokens: 100, // 6 shards * ~30 tokens = ~180 tokens -> triggers tree-reduce
	})
	if err != nil {
		t.Fatalf("MapReduce() error = %v", err)
	}
	if res.Stats.Succeeded != 6 || res.Stats.Failed != 0 {
		t.Fatalf("unexpected stats: %+v", res.Stats)
	}
	if res.Stats.TreeReduceLevels == 0 {
		t.Fatalf("expected TreeReduceLevels > 0, got %+v", res.Stats)
	}
	if !strings.HasPrefix(res.Result, "SYNTHESIS:") {
		t.Fatalf("unexpected Result = %q", res.Result)
	}
}

func TestEngineRetriesAndFailFast(t *testing.T) {
	var attempts atomic.Int64
	retryMock := &mockCompleter{
		fn: func(_ context.Context, _ llm.Request) (llm.Response, error) {
			n := attempts.Add(1)
			if n == 1 {
				return llm.Response{}, &llm.APIError{StatusCode: 429, Body: "rate limit"}
			}
			return llm.Response{Text: "recovered"}, nil
		},
	}

	eng := New(retryMock)
	res, err := eng.Map(context.Background(), []shard.Item{{Index: 0, Label: "a", Content: "b"}}, Options{
		MapPrompt:    "hi {{item}}",
		MapModel:     "m",
		Retries:      1,
		ShardTimeout: time.Second,
	})
	if err != nil || res.Results[0].Output != "recovered" {
		t.Fatalf("expected retry recovery, got res=%+v err=%v", res, err)
	}

	failFastMock := &mockCompleter{
		fn: func(_ context.Context, _ llm.Request) (llm.Response, error) {
			return llm.Response{}, &llm.APIError{StatusCode: 400, Body: "bad request"}
		},
	}
	_, err = New(failFastMock).Map(context.Background(), []shard.Item{
		{Index: 0, Label: "a", Content: "1"},
		{Index: 1, Label: "b", Content: "2"},
	}, Options{
		MapPrompt: "hi",
		MapModel:  "m",
		OnError:   FailFast,
	})
	if err == nil {
		t.Fatal("expected FailFast error, got nil")
	}
	var apiErr *llm.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 400 {
		t.Fatalf("expected 400 APIError, got %v", err)
	}
}

func TestEngineFilter(t *testing.T) {
	mock := &mockCompleter{
		fn: func(_ context.Context, req llm.Request) (llm.Response, error) {
			if strings.Contains(req.Prompt, "auth.go") {
				return llm.Response{Text: "```json\n{\"match\": true, \"reason\": \"handles JWT\"}\n```"}, nil
			}
			return llm.Response{Text: `{"match": false, "reason": "unrelated"}`}, nil
		},
	}

	res, err := New(mock).Filter(context.Background(), []shard.Item{
		{Index: 0, Label: "auth.go", Content: "verifyJWT()"},
		{Index: 1, Label: "math.go", Content: "add(a, b)"},
	}, Options{
		PredicatePrompt: "Does this file handle authentication?",
		MapModel:        "z-ai/glm-5.3-flash",
	})
	if err != nil {
		t.Fatalf("Filter() error = %v", err)
	}
	if len(res.Matches) != 1 || res.Matches[0].Label != "auth.go" {
		t.Fatalf("Matches = %+v, want [auth.go]", res.Matches)
	}
}

func TestOptionsCaps(t *testing.T) {
	got := (Options{
		Concurrency:  999,
		Retries:      99,
		ShardTimeout: time.Hour,
	}).withDefaults()
	if got.Concurrency != MaxConcurrency {
		t.Fatalf("Concurrency = %d, want %d", got.Concurrency, MaxConcurrency)
	}
	if got.Retries != MaxRetries {
		t.Fatalf("Retries = %d, want %d", got.Retries, MaxRetries)
	}
	if got.ShardTimeout != MaxShardTimeout {
		t.Fatalf("ShardTimeout = %v, want %v", got.ShardTimeout, MaxShardTimeout)
	}
}

func TestBuildShardMessagesPromptCaching(t *testing.T) {
	sys, usr := buildShardMessages("Audit for bugs.", shard.Item{Index: 0, Label: "a.go", Content: "pkg"})
	if sys != "Audit for bugs." || !strings.Contains(usr, "a.go") {
		t.Fatalf("got sys=%q usr=%q", sys, usr)
	}
	sys2, usr2 := buildShardMessages("Check {{label}}: {{item}}", shard.Item{Index: 0, Label: "a.go", Content: "pkg"})
	if sys2 != "" || usr2 != "Check a.go: pkg" {
		t.Fatalf("got sys2=%q usr2=%q", sys2, usr2)
	}
}
