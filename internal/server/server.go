// Package server exposes funnel's map-reduce, map, filter, and reduce
// primitives over the Model Context Protocol (MCP).
package server

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/Lobarr/funnel/internal/engine"
	"github.com/Lobarr/funnel/internal/shard"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Config provides server-wide defaults and ceilings for MCP tool invocations.
type Config struct {
	Version            string
	DefaultMapModel    string
	DefaultReduceModel string
	MaxItems           int
	MaxTotalBytes      int
	MaxConcurrency     int
	RootDir            string
}

func (c Config) withDefaults() Config {
	if c.Version == "" {
		c.Version = "v0.1.0"
	}
	if c.MaxItems <= 0 {
		c.MaxItems = shard.DefaultMaxItems
	}
	if c.MaxTotalBytes <= 0 {
		c.MaxTotalBytes = shard.DefaultMaxTotalBytes
	}
	if c.MaxConcurrency <= 0 {
		c.MaxConcurrency = engine.MaxConcurrency
	}
	if c.RootDir == "" {
		c.RootDir = "."
	}
	return c
}

// InputArgs defines common shard input sources shared by map-based tools.
type InputArgs struct {
	Items         []string `json:"items,omitempty" jsonschema:"Inline strings to process in parallel"`
	Paths         []string `json:"paths,omitempty" jsonschema:"File paths to read out-of-band on the server"`
	Glob          string   `json:"glob,omitempty" jsonschema:"Glob pattern (supports ** and respects .gitignore) to read files out-of-band"`
	ChunksFrom    string   `json:"chunks_from,omitempty" jsonschema:"Single large file path to split into line-based chunks"`
	ChunkLines    int      `json:"chunk_lines,omitempty" jsonschema:"Lines per chunk when using chunks_from (default 200)"`
	MaxItems      int      `json:"max_items,omitempty" jsonschema:"Maximum number of items/files allowed (default 256)"`
	MaxTotalBytes int      `json:"max_total_bytes,omitempty" jsonschema:"Maximum total bytes allowed across all inputs"`
}

// MapReduceArgs configures the funnel_map_reduce tool.
type MapReduceArgs struct {
	InputArgs
	MapPrompt       string `json:"map_prompt" jsonschema:"Prompt applied to each shard (supports {{item}}, {{label}}, {{index}})"`
	ReducePrompt    string `json:"reduce_prompt" jsonschema:"Prompt used to synthesize all map shard outputs"`
	MapModel        string `json:"map_model,omitempty" jsonschema:"Model ID for map shards (defaults to FUNNEL_MAP_MODEL)"`
	ReduceModel     string `json:"reduce_model,omitempty" jsonschema:"Model ID for reduce step (defaults to map_model)"`
	Concurrency     int    `json:"concurrency,omitempty" jsonschema:"Max parallel shard requests (default 8)"`
	Retries         int    `json:"retries,omitempty" jsonschema:"Retries per shard on transient errors (default 2)"`
	TimeoutSeconds  int    `json:"timeout_seconds,omitempty" jsonschema:"Per-shard timeout in seconds (default 60)"`
	MaxReduceTokens int    `json:"max_reduce_tokens,omitempty" jsonschema:"Token budget before automatic tree-reduction (default 48000)"`
	OnError         string `json:"on_error,omitempty" jsonschema:"Failure policy: best_effort (default) or fail_fast"`
	IncludeRaw      bool   `json:"include_raw,omitempty" jsonschema:"Include individual shard outputs in the response (default false)"`
}

// MapArgs configures the funnel_map tool.
type MapArgs struct {
	InputArgs
	MapPrompt      string `json:"map_prompt" jsonschema:"Prompt applied to each shard (supports {{item}}, {{label}}, {{index}})"`
	MapModel       string `json:"map_model,omitempty" jsonschema:"Model ID for map shards (defaults to FUNNEL_MAP_MODEL)"`
	Concurrency    int    `json:"concurrency,omitempty" jsonschema:"Max parallel shard requests (default 8)"`
	Retries        int    `json:"retries,omitempty" jsonschema:"Retries per shard on transient errors (default 2)"`
	TimeoutSeconds int    `json:"timeout_seconds,omitempty" jsonschema:"Per-shard timeout in seconds (default 60)"`
	JSONMode       bool   `json:"json_mode,omitempty" jsonschema:"Request JSON object output from each shard"`
	OnError        string `json:"on_error,omitempty" jsonschema:"Failure policy: best_effort (default) or fail_fast"`
}

// FilterArgs configures the funnel_filter tool.
type FilterArgs struct {
	InputArgs
	PredicatePrompt string `json:"predicate_prompt" jsonschema:"Yes/no condition to evaluate against every item in parallel"`
	Model           string `json:"model,omitempty" jsonschema:"Model ID for predicate evaluation (defaults to FUNNEL_MAP_MODEL)"`
	Concurrency     int    `json:"concurrency,omitempty" jsonschema:"Max parallel shard requests (default 8)"`
	Retries         int    `json:"retries,omitempty" jsonschema:"Retries per shard on transient errors (default 2)"`
	TimeoutSeconds  int    `json:"timeout_seconds,omitempty" jsonschema:"Per-shard timeout in seconds (default 60)"`
}

// ReduceArgs configures the standalone funnel_reduce tool.
type ReduceArgs struct {
	Inputs          []string `json:"inputs" jsonschema:"Intermediate results to synthesize"`
	ReducePrompt    string   `json:"reduce_prompt" jsonschema:"Prompt used to synthesize all inputs"`
	Model           string   `json:"model,omitempty" jsonschema:"Model ID for reduction (defaults to FUNNEL_REDUCE_MODEL or FUNNEL_MAP_MODEL)"`
	Concurrency     int      `json:"concurrency,omitempty" jsonschema:"Max parallel tree-reduce requests (default 8)"`
	Retries         int      `json:"retries,omitempty" jsonschema:"Retries on transient errors (default 2)"`
	TimeoutSeconds  int      `json:"timeout_seconds,omitempty" jsonschema:"Per-call timeout in seconds (default 60)"`
	MaxReduceTokens int      `json:"max_reduce_tokens,omitempty" jsonschema:"Token budget before automatic tree-reduction (default 48000)"`
}

// New creates an MCP Server wired to eng and cfg.
func New(eng *engine.Engine, cfg Config) *mcp.Server {
	cfg = cfg.withDefaults()
	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "funnel",
		Version: cfg.Version,
	}, nil)

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "funnel_map_reduce",
		Description: "Run map_prompt across many items/files in parallel out-of-band, automatically tree-reduce if needed, and return only the final synthesis.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args MapReduceArgs) (*mcp.CallToolResult, any, error) {
		return handleMapReduce(ctx, eng, cfg, args)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "funnel_map",
		Description: "Run map_prompt across many items/files in parallel and return all per-item outputs.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args MapArgs) (*mcp.CallToolResult, any, error) {
		return handleMap(ctx, eng, cfg, args)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "funnel_filter",
		Description: "Evaluate a yes/no predicate_prompt across many items/files in parallel and return only the matching subset with 1-line reasons.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args FilterArgs) (*mcp.CallToolResult, any, error) {
		return handleFilter(ctx, eng, cfg, args)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "funnel_reduce",
		Description: "Synthesize an array of inputs with reduce_prompt, using automatic tree-reduction when inputs exceed token limits.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args ReduceArgs) (*mcp.CallToolResult, any, error) {
		return handleReduce(ctx, eng, cfg, args)
	})

	return srv
}

func loadItems(cfg Config, in InputArgs) ([]shard.Item, error) {
	return shard.Load(shard.Spec{
		Items:         in.Items,
		Paths:         in.Paths,
		Glob:          in.Glob,
		ChunksFrom:    in.ChunksFrom,
		ChunkLines:    in.ChunkLines,
		MaxItems:      clampCeiling(in.MaxItems, cfg.MaxItems),
		MaxTotalBytes: clampCeiling(in.MaxTotalBytes, cfg.MaxTotalBytes),
		RootDir:       cfg.RootDir,
	})
}

func handleMapReduce(ctx context.Context, eng *engine.Engine, cfg Config, args MapReduceArgs) (*mcp.CallToolResult, any, error) {
	items, err := loadItems(cfg, args.InputArgs)
	if err != nil {
		return nil, nil, err
	}
	res, err := eng.MapReduce(ctx, items, engine.Options{
		MapPrompt:       args.MapPrompt,
		ReducePrompt:    args.ReducePrompt,
		MapModel:        firstNonEmpty(args.MapModel, cfg.DefaultMapModel),
		ReduceModel:     firstNonEmpty(args.ReduceModel, cfg.DefaultReduceModel, args.MapModel, cfg.DefaultMapModel),
		Concurrency:     clampCeiling(args.Concurrency, cfg.MaxConcurrency),
		Retries:         args.Retries,
		ShardTimeout:    time.Duration(args.TimeoutSeconds) * time.Second,
		MaxReduceTokens: args.MaxReduceTokens,
		OnError:         engine.ErrorPolicy(args.OnError),
	})
	if err != nil {
		return nil, nil, err
	}
	if !args.IncludeRaw {
		res.Raw = nil
	}
	return jsonResult(res)
}

func handleMap(ctx context.Context, eng *engine.Engine, cfg Config, args MapArgs) (*mcp.CallToolResult, any, error) {
	items, err := loadItems(cfg, args.InputArgs)
	if err != nil {
		return nil, nil, err
	}
	res, err := eng.Map(ctx, items, engine.Options{
		MapPrompt:    args.MapPrompt,
		MapModel:     firstNonEmpty(args.MapModel, cfg.DefaultMapModel),
		Concurrency:  clampCeiling(args.Concurrency, cfg.MaxConcurrency),
		Retries:      args.Retries,
		ShardTimeout: time.Duration(args.TimeoutSeconds) * time.Second,
		JSONMode:     args.JSONMode,
		OnError:      engine.ErrorPolicy(args.OnError),
	})
	if err != nil {
		return nil, nil, err
	}
	return jsonResult(res)
}

func handleFilter(ctx context.Context, eng *engine.Engine, cfg Config, args FilterArgs) (*mcp.CallToolResult, any, error) {
	items, err := loadItems(cfg, args.InputArgs)
	if err != nil {
		return nil, nil, err
	}
	res, err := eng.Filter(ctx, items, engine.Options{
		PredicatePrompt: args.PredicatePrompt,
		MapModel:        firstNonEmpty(args.Model, cfg.DefaultMapModel),
		Concurrency:     clampCeiling(args.Concurrency, cfg.MaxConcurrency),
		Retries:         args.Retries,
		ShardTimeout:    time.Duration(args.TimeoutSeconds) * time.Second,
	})
	if err != nil {
		return nil, nil, err
	}
	return jsonResult(res)
}

func handleReduce(ctx context.Context, eng *engine.Engine, cfg Config, args ReduceArgs) (*mcp.CallToolResult, any, error) {
	if len(args.Inputs) > cfg.MaxItems {
		return nil, nil, fmt.Errorf("%w: max_items=%d reached", shard.ErrLimitExceeded, cfg.MaxItems)
	}
	totalBytes := 0
	for _, in := range args.Inputs {
		totalBytes += len(in)
		if totalBytes > cfg.MaxTotalBytes {
			return nil, nil, fmt.Errorf("%w: max_total_bytes=%d exceeded", shard.ErrLimitExceeded, cfg.MaxTotalBytes)
		}
	}
	res, err := eng.Reduce(ctx, args.Inputs, engine.Options{
		ReducePrompt:    args.ReducePrompt,
		ReduceModel:     firstNonEmpty(args.Model, cfg.DefaultReduceModel, cfg.DefaultMapModel),
		Concurrency:     clampCeiling(args.Concurrency, cfg.MaxConcurrency),
		Retries:         args.Retries,
		ShardTimeout:    time.Duration(args.TimeoutSeconds) * time.Second,
		MaxReduceTokens: args.MaxReduceTokens,
	})
	if err != nil {
		return nil, nil, err
	}
	return jsonResult(res)
}

func jsonResult(v any) (*mcp.CallToolResult, any, error) {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return nil, nil, fmt.Errorf("marshal result: %w", err)
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{
			&mcp.TextContent{Text: string(data)},
		},
	}, nil, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func clampCeiling(val, ceiling int) int {
	if ceiling > 0 && (val <= 0 || val > ceiling) {
		return ceiling
	}
	return val
}
