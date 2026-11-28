package server

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Lobarr/funnel/internal/engine"
	"github.com/Lobarr/funnel/internal/llm"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type stubCompleter struct{}

func (stubCompleter) Complete(_ context.Context, req llm.Request) (llm.Response, error) {
	if strings.Contains(req.Prompt, "Shard Results:") {
		return llm.Response{Text: "final synthesis"}, nil
	}
	if req.JSONMode {
		return llm.Response{Text: `{"match": true, "reason": "matched"}`}, nil
	}
	return llm.Response{Text: "shard output"}, nil
}

func TestHandlersAndServer(t *testing.T) {
	eng := engine.New(stubCompleter{})
	cfg := Config{DefaultMapModel: "z-ai/glm-5.3-flash"}

	if srv := New(eng, cfg); srv == nil {
		t.Fatal("New() returned nil")
	}

	res, _, err := handleMapReduce(context.Background(), eng, cfg, MapReduceArgs{
		InputArgs:    InputArgs{Items: []string{"a", "b"}},
		MapPrompt:    "check {{item}}",
		ReducePrompt: "summarize",
	})
	if err != nil {
		t.Fatalf("handleMapReduce() error = %v", err)
	}
	text := res.Content[0].(*mcp.TextContent).Text
	var mr engine.MapReduceResult
	if err := json.Unmarshal([]byte(text), &mr); err != nil {
		t.Fatalf("unmarshal result: %v", err)
	}
	if mr.Result != "final synthesis" || mr.Raw != nil {
		t.Fatalf("unexpected MapReduceResult: %+v", mr)
	}

	fRes, _, err := handleFilter(context.Background(), eng, cfg, FilterArgs{
		InputArgs:       InputArgs{Items: []string{"x"}},
		PredicatePrompt: "is x valid?",
	})
	if err != nil {
		t.Fatalf("handleFilter() error = %v", err)
	}
	fText := fRes.Content[0].(*mcp.TextContent).Text
	var fr engine.FilterResult
	if err := json.Unmarshal([]byte(fText), &fr); err != nil {
		t.Fatalf("unmarshal filter result: %v", err)
	}
	if len(fr.Matches) != 1 {
		t.Fatalf("Matches = %+v, want 1 match", fr.Matches)
	}
}

func TestMCPProtocolEndToEnd(t *testing.T) {
	ctx := context.Background()
	eng := engine.New(stubCompleter{})
	srv := New(eng, Config{DefaultMapModel: "z-ai/glm-5.3-flash"})

	srvTransport, cliTransport := mcp.NewInMemoryTransports()
	srvSession, err := srv.Connect(ctx, srvTransport, nil)
	if err != nil {
		t.Fatalf("srv.Connect() error = %v", err)
	}
	defer srvSession.Close()

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "v0.1.0"}, nil)
	cliSession, err := client.Connect(ctx, cliTransport, nil)
	if err != nil {
		t.Fatalf("client.Connect() error = %v", err)
	}
	defer cliSession.Close()

	tools, err := cliSession.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools() error = %v", err)
	}
	if len(tools.Tools) != 4 {
		t.Fatalf("len(ListTools) = %d, want 4", len(tools.Tools))
	}

	callRes, err := cliSession.CallTool(ctx, &mcp.CallToolParams{
		Name: "funnel_map_reduce",
		Arguments: map[string]any{
			"items":         []string{"one", "two"},
			"map_prompt":    "summarize {{item}}",
			"reduce_prompt": "combine",
		},
	})
	if err != nil {
		t.Fatalf("CallTool() error = %v", err)
	}
	if callRes.IsError || len(callRes.Content) == 0 {
		t.Fatalf("unexpected CallToolResult: %+v", callRes)
	}
	got := callRes.Content[0].(*mcp.TextContent).Text
	if !strings.Contains(got, "final synthesis") {
		t.Fatalf("CallTool text = %q, want 'final synthesis'", got)
	}
}
