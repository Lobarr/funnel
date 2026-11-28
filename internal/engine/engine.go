// Package engine executes bounded parallel map, filter, and tree-reduce
// operations over shard items using an LLM Completer.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Lobarr/funnel/internal/llm"
	"github.com/Lobarr/funnel/internal/shard"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const (
	// DefaultConcurrency is the default number of parallel shard workers.
	DefaultConcurrency = 8
	// MaxConcurrency is the upper ceiling on parallel shard workers.
	MaxConcurrency = 32
	// DefaultRetries is the default retry count for transient shard errors.
	DefaultRetries = 2
	// MaxRetries is the upper ceiling on per-shard retries.
	MaxRetries = 5
	// DefaultShardTimeout is the default per-shard timeout.
	DefaultShardTimeout = 60 * time.Second
	// MaxShardTimeout is the upper ceiling on per-shard timeout.
	MaxShardTimeout = 10 * time.Minute
	// DefaultMaxReduceTokens triggers tree-reduction when map outputs exceed it.
	DefaultMaxReduceTokens = 48000
)

// ErrorPolicy controls how shard failures affect a Map or MapReduce run.
type ErrorPolicy string

const (
	// BestEffort continues reducing successful shards and reports failures in Stats/Errors.
	BestEffort ErrorPolicy = "best_effort"
	// FailFast cancels all remaining shards on the first unrecoverable error.
	FailFast ErrorPolicy = "fail_fast"
)

// Completer is the minimal LLM interface required by Engine.
type Completer interface {
	Complete(ctx context.Context, req llm.Request) (llm.Response, error)
}

// Options configures a Map, Filter, Reduce, or MapReduce run.
type Options struct {
	MapPrompt       string
	ReducePrompt    string
	PredicatePrompt string
	MapModel        string
	ReduceModel     string
	Concurrency     int
	Retries         int
	ShardTimeout    time.Duration
	MaxReduceTokens int
	OnError         ErrorPolicy
	JSONMode        bool
}

func (o Options) withDefaults() Options {
	if o.Concurrency <= 0 {
		o.Concurrency = DefaultConcurrency
	} else if o.Concurrency > MaxConcurrency {
		o.Concurrency = MaxConcurrency
	}
	if o.Retries < 0 {
		o.Retries = 0
	} else if o.Retries > MaxRetries {
		o.Retries = MaxRetries
	}
	if o.ShardTimeout <= 0 {
		o.ShardTimeout = DefaultShardTimeout
	} else if o.ShardTimeout > MaxShardTimeout {
		o.ShardTimeout = MaxShardTimeout
	}
	if o.MaxReduceTokens <= 0 {
		o.MaxReduceTokens = DefaultMaxReduceTokens
	}
	if o.OnError == "" {
		o.OnError = BestEffort
	}
	if o.ReduceModel == "" {
		o.ReduceModel = o.MapModel
	}
	return o
}

// ShardError records a single failed shard.
type ShardError struct {
	Index int    `json:"index"`
	Label string `json:"label"`
	Error string `json:"error"`
}

// ShardResult holds the output for a single mapped shard.
type ShardResult struct {
	Index  int    `json:"index"`
	Label  string `json:"label"`
	Output string `json:"output,omitempty"`
	Error  string `json:"error,omitempty"`
}

// FilterMatch represents a single item that matched a Filter predicate.
type FilterMatch struct {
	Index  int    `json:"index"`
	Label  string `json:"label"`
	Reason string `json:"reason,omitempty"`
}

// Stats summarizes execution metrics for an Engine run.
type Stats struct {
	TotalItems             int   `json:"total_items"`
	Succeeded              int   `json:"succeeded"`
	Failed                 int   `json:"failed"`
	TreeReduceLevels       int   `json:"tree_reduce_levels"`
	PromptTokens           int   `json:"prompt_tokens"`
	CompletionTokens       int   `json:"completion_tokens"`
	KeptOutOfContextTokens int   `json:"kept_out_of_context_tokens"`
	DurationMS             int64 `json:"duration_ms"`
}

// MapReduceResult is returned by MapReduce and Reduce.
type MapReduceResult struct {
	Result string        `json:"result"`
	Raw    []ShardResult `json:"raw,omitempty"`
	Stats  Stats         `json:"stats"`
	Errors []ShardError  `json:"errors,omitempty"`
}

// MapResult is returned by Map.
type MapResult struct {
	Results []ShardResult `json:"results"`
	Stats   Stats         `json:"stats"`
	Errors  []ShardError  `json:"errors,omitempty"`
}

// FilterResult is returned by Filter.
type FilterResult struct {
	Matches []FilterMatch `json:"matches"`
	Stats   Stats         `json:"stats"`
	Errors  []ShardError  `json:"errors,omitempty"`
}

// Engine orchestrates parallel LLM shard execution.
type Engine struct {
	completer     Completer
	shardCounter  metric.Int64Counter
	runDurationMS metric.Int64Histogram
}

// New constructs an Engine backed by c.
func New(c Completer) *Engine {
	meter := otel.Meter("funnel")
	shardCounter, _ := meter.Int64Counter("funnel.shards.total", metric.WithDescription("Total shards processed"))
	runDurationMS, _ := meter.Int64Histogram("funnel.run.duration_ms", metric.WithDescription("Funnel run duration in milliseconds"))
	return &Engine{
		completer:     c,
		shardCounter:  shardCounter,
		runDurationMS: runDurationMS,
	}
}

// MapReduce runs map across items in parallel and synthesizes outputs via Reduce.
func (e *Engine) MapReduce(ctx context.Context, items []shard.Item, opts Options) (MapReduceResult, error) {
	start := time.Now()
	ctx, span := otel.Tracer("funnel").Start(ctx, "funnel.map_reduce")
	defer span.End()
	span.SetAttributes(attribute.Int("funnel.items.total", len(items)))

	opts = opts.withDefaults()
	if opts.MapPrompt == "" {
		err := errors.New("map_prompt is required")
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return MapReduceResult{}, err
	}
	if opts.ReducePrompt == "" {
		err := errors.New("reduce_prompt is required")
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return MapReduceResult{}, err
	}

	mapped, err := e.Map(ctx, items, opts)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return MapReduceResult{}, err
	}
	if mapped.Stats.Succeeded == 0 {
		err := errors.New("all map shards failed")
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return MapReduceResult{
			Stats:  mapped.Stats,
			Errors: mapped.Errors,
		}, err
	}

	var reduceInputs []string
	outOfContext := 0
	for _, r := range mapped.Results {
		if r.Error != "" {
			continue
		}
		outOfContext += llm.EstimateTokens(r.Output)
		reduceInputs = append(reduceInputs, fmt.Sprintf("[%s]\n%s", r.Label, r.Output))
	}

	reduced, err := e.Reduce(ctx, reduceInputs, opts)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return MapReduceResult{}, err
	}

	stats := mapped.Stats
	stats.TreeReduceLevels = reduced.Stats.TreeReduceLevels
	stats.PromptTokens += reduced.Stats.PromptTokens
	stats.CompletionTokens += reduced.Stats.CompletionTokens
	stats.KeptOutOfContextTokens = outOfContext
	stats.DurationMS = time.Since(start).Milliseconds()

	span.SetAttributes(
		attribute.Int("funnel.items.succeeded", stats.Succeeded),
		attribute.Int("funnel.items.failed", stats.Failed),
		attribute.Int("funnel.tree_reduce.levels", stats.TreeReduceLevels),
		attribute.Int("funnel.tokens.kept_out_of_context", stats.KeptOutOfContextTokens),
	)
	if e.runDurationMS != nil {
		e.runDurationMS.Record(ctx, stats.DurationMS, metric.WithAttributes(attribute.String("op", "map_reduce")))
	}
	logFromContext(ctx).Info("map_reduce completed",
		"total", stats.TotalItems,
		"succeeded", stats.Succeeded,
		"failed", stats.Failed,
		"tree_reduce_levels", stats.TreeReduceLevels,
		"kept_out_of_context_tokens", stats.KeptOutOfContextTokens,
		"duration_ms", stats.DurationMS,
	)

	return MapReduceResult{
		Result: reduced.Result,
		Raw:    mapped.Results,
		Stats:  stats,
		Errors: mapped.Errors,
	}, nil
}

// Map applies opts.MapPrompt across items concurrently and returns ordered results.
func (e *Engine) Map(ctx context.Context, items []shard.Item, opts Options) (MapResult, error) {
	start := time.Now()
	ctx, span := otel.Tracer("funnel").Start(ctx, "funnel.map")
	defer span.End()
	span.SetAttributes(attribute.Int("funnel.items.total", len(items)))

	opts = opts.withDefaults()
	if len(items) == 0 {
		return MapResult{}, errors.New("no items to map")
	}

	results := make([]ShardResult, len(items))
	var promptTokens, completionTokens atomic.Int64
	var succeeded, failed atomic.Int64

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	sem := make(chan struct{}, opts.Concurrency)
	var wg sync.WaitGroup
	var firstErr error
	var errOnce sync.Once

	for i, item := range items {
		wg.Add(1)
		go func(idx int, it shard.Item) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-runCtx.Done():
				results[idx] = ShardResult{Index: it.Index, Label: it.Label, Error: runCtx.Err().Error()}
				failed.Add(1)
				return
			}

			shardCtx, shardSpan := otel.Tracer("funnel").Start(runCtx, "funnel.shard")
			shardSpan.SetAttributes(
				attribute.Int("funnel.shard.index", it.Index),
				attribute.String("funnel.shard.label", it.Label),
			)

			system, prompt := buildShardMessages(opts.MapPrompt, it)
			resp, err := e.completeWithRetry(shardCtx, llm.Request{
				Model:    opts.MapModel,
				System:   system,
				Prompt:   prompt,
				JSONMode: opts.JSONMode,
			}, opts.Retries, opts.ShardTimeout)
			if err != nil {
				shardSpan.RecordError(err)
				shardSpan.SetStatus(codes.Error, err.Error())
				shardSpan.End()
				if e.shardCounter != nil {
					e.shardCounter.Add(runCtx, 1, metric.WithAttributes(attribute.String("status", "error")))
				}
				results[idx] = ShardResult{Index: it.Index, Label: it.Label, Error: err.Error()}
				failed.Add(1)
				if opts.OnError == FailFast {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
				}
				return
			}
			shardSpan.End()
			if e.shardCounter != nil {
				e.shardCounter.Add(runCtx, 1, metric.WithAttributes(attribute.String("status", "ok")))
			}

			promptTokens.Add(int64(resp.PromptTokens))
			completionTokens.Add(int64(resp.CompletionTokens))
			results[idx] = ShardResult{
				Index:  it.Index,
				Label:  it.Label,
				Output: resp.Text,
			}
			succeeded.Add(1)
		}(i, item)
	}
	wg.Wait()

	var shardErrs []ShardError
	for _, r := range results {
		if r.Error != "" {
			shardErrs = append(shardErrs, ShardError{
				Index: r.Index,
				Label: r.Label,
				Error: r.Error,
			})
		}
	}

	res := MapResult{
		Results: results,
		Errors:  shardErrs,
		Stats: Stats{
			TotalItems:       len(items),
			Succeeded:        int(succeeded.Load()),
			Failed:           int(failed.Load()),
			PromptTokens:     int(promptTokens.Load()),
			CompletionTokens: int(completionTokens.Load()),
			DurationMS:       time.Since(start).Milliseconds(),
		},
	}
	if firstErr != nil {
		return res, firstErr
	}
	return res, nil
}

// Filter evaluates opts.PredicatePrompt across items in parallel and returns matches.
func (e *Engine) Filter(ctx context.Context, items []shard.Item, opts Options) (FilterResult, error) {
	ctx, span := otel.Tracer("funnel").Start(ctx, "funnel.filter")
	defer span.End()
	span.SetAttributes(attribute.Int("funnel.items.total", len(items)))

	if opts.PredicatePrompt == "" {
		return FilterResult{}, errors.New("predicate_prompt is required")
	}

	filterOpts := opts
	filterOpts.JSONMode = true
	filterOpts.MapPrompt = fmt.Sprintf(
		"Evaluate whether the following item satisfies this condition:\n%s\n\n"+
			"Respond ONLY with valid JSON: {\"match\": true|false, \"reason\": \"concise 1-sentence reason\"}.\n\n"+
			"Item ({{label}}):\n{{item}}",
		opts.PredicatePrompt,
	)

	mapped, err := e.Map(ctx, items, filterOpts)
	if err != nil {
		return FilterResult{Stats: mapped.Stats, Errors: mapped.Errors}, err
	}

	var matches []FilterMatch
	errs := append([]ShardError(nil), mapped.Errors...)
	for _, r := range mapped.Results {
		if r.Error != "" {
			continue
		}
		m, ok, parseErr := parseFilterJSON(r.Output)
		if parseErr != nil {
			errs = append(errs, ShardError{
				Index: r.Index,
				Label: r.Label,
				Error: fmt.Sprintf("parse filter json: %v", parseErr),
			})
			continue
		}
		if ok {
			matches = append(matches, FilterMatch{
				Index:  r.Index,
				Label:  r.Label,
				Reason: m.Reason,
			})
		}
	}

	return FilterResult{
		Matches: matches,
		Stats:   mapped.Stats,
		Errors:  errs,
	}, nil
}

// Reduce synthesizes inputs using opts.ReducePrompt, applying tree-reduction
// automatically if inputs exceed opts.MaxReduceTokens.
func (e *Engine) Reduce(ctx context.Context, inputs []string, opts Options) (MapReduceResult, error) {
	start := time.Now()
	ctx, span := otel.Tracer("funnel").Start(ctx, "funnel.reduce")
	defer span.End()
	span.SetAttributes(attribute.Int("funnel.items.total", len(inputs)))

	opts = opts.withDefaults()
	if len(inputs) == 0 {
		return MapReduceResult{}, errors.New("no inputs to reduce")
	}
	if opts.ReducePrompt == "" {
		return MapReduceResult{}, errors.New("reduce_prompt is required")
	}

	var stats Stats
	stats.TotalItems = len(inputs)
	current := inputs
	levels := 0

	// Tree-reduce in chunks until the combined payload fits within MaxReduceTokens.
	batchBudget := int(float64(opts.MaxReduceTokens) * 0.7)
	if batchBudget < 256 {
		batchBudget = 256
	}

	for totalTokens(current) > opts.MaxReduceTokens && len(current) > 1 {
		levels++
		batches := partitionByTokens(current, batchBudget)
		if len(batches) == len(current) {
			// Single items already exceed budget; fall through to final reduce.
			break
		}

		next := make([]string, len(batches))
		sem := make(chan struct{}, opts.Concurrency)
		var wg sync.WaitGroup
		var mu sync.Mutex
		var batchErr error

		for i, batch := range batches {
			wg.Add(1)
			go func(idx int, b []string) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()

				prompt := buildReducePrompt(opts.ReducePrompt, b, true)
				resp, err := e.completeWithRetry(ctx, llm.Request{
					Model:  opts.ReduceModel,
					Prompt: prompt,
				}, opts.Retries, opts.ShardTimeout)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					if batchErr == nil {
						batchErr = err
					}
					return
				}
				stats.PromptTokens += resp.PromptTokens
				stats.CompletionTokens += resp.CompletionTokens
				next[idx] = resp.Text
			}(i, batch)
		}
		wg.Wait()
		if batchErr != nil {
			return MapReduceResult{}, fmt.Errorf("tree-reduce level %d: %w", levels, batchErr)
		}
		current = next
	}

	finalPrompt := buildReducePrompt(opts.ReducePrompt, current, false)
	resp, err := e.completeWithRetry(ctx, llm.Request{
		Model:  opts.ReduceModel,
		Prompt: finalPrompt,
	}, opts.Retries, opts.ShardTimeout)
	if err != nil {
		return MapReduceResult{}, fmt.Errorf("final reduce: %w", err)
	}

	stats.Succeeded = len(inputs)
	stats.TreeReduceLevels = levels
	stats.PromptTokens += resp.PromptTokens
	stats.CompletionTokens += resp.CompletionTokens
	stats.DurationMS = time.Since(start).Milliseconds()

	return MapReduceResult{
		Result: resp.Text,
		Stats:  stats,
	}, nil
}

func (e *Engine) completeWithRetry(ctx context.Context, req llm.Request, retries int, timeout time.Duration) (llm.Response, error) {
	var lastErr error
	for attempt := 0; attempt <= retries; attempt++ {
		if ctx.Err() != nil {
			return llm.Response{}, ctx.Err()
		}
		callCtx, cancel := context.WithTimeout(ctx, timeout)
		resp, err := e.completer.Complete(callCtx, req)
		cancel()
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if !llm.IsRetryable(err) || attempt == retries {
			break
		}
		backoff := time.Duration(1<<attempt) * 200 * time.Millisecond
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return llm.Response{}, ctx.Err()
		}
	}
	return llm.Response{}, lastErr
}

func buildShardMessages(tmpl string, it shard.Item) (system, prompt string) {
	if strings.Contains(tmpl, "{{item}}") || strings.Contains(tmpl, "{{label}}") || strings.Contains(tmpl, "{{index}}") {
		return "", renderTemplate(tmpl, it)
	}
	return strings.TrimSpace(tmpl), fmt.Sprintf("Item (%s):\n%s", it.Label, it.Content)
}

func renderTemplate(tmpl string, it shard.Item) string {
	hasPlaceholder := strings.Contains(tmpl, "{{item}}")
	replacer := strings.NewReplacer(
		"{{item}}", it.Content,
		"{{label}}", it.Label,
		"{{index}}", strconv.Itoa(it.Index),
	)
	out := replacer.Replace(tmpl)
	if !hasPlaceholder {
		out = fmt.Sprintf("%s\n\nItem (%s):\n%s", strings.TrimSpace(out), it.Label, it.Content)
	}
	return out
}

func buildReducePrompt(instruction string, inputs []string, intermediate bool) string {
	var sb strings.Builder
	if intermediate {
		sb.WriteString("You are performing an intermediate reduction over a subset of shard results. Preserve all concrete facts, file paths, numbers, and findings.\n\n")
	}
	sb.WriteString("Synthesize strictly from the Shard Results below; do not call tools or invoke commands.\n\n")
	sb.WriteString(strings.TrimSpace(instruction))
	sb.WriteString("\n\nShard Results:\n")
	for i, in := range inputs {
		sb.WriteString(fmt.Sprintf("--- Shard %d ---\n%s\n", i+1, in))
	}
	return sb.String()
}

func totalTokens(items []string) int {
	sum := 0
	for _, s := range items {
		sum += llm.EstimateTokens(s)
	}
	return sum
}

func partitionByTokens(items []string, budget int) [][]string {
	var batches [][]string
	var cur []string
	curTok := 0
	for _, s := range items {
		t := llm.EstimateTokens(s)
		if len(cur) > 0 && curTok+t > budget {
			batches = append(batches, cur)
			cur = nil
			curTok = 0
		}
		cur = append(cur, s)
		curTok += t
	}
	if len(cur) > 0 {
		batches = append(batches, cur)
	}
	return batches
}

type filterPayload struct {
	Match  bool   `json:"match"`
	Reason string `json:"reason"`
}

func logFromContext(ctx context.Context) *slog.Logger {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return slog.Default()
	}
	return slog.Default().With(
		slog.String("trace_id", sc.TraceID().String()),
		slog.String("span_id", sc.SpanID().String()),
	)
}

func parseFilterJSON(raw string) (filterPayload, bool, error) {
	cleaned := strings.TrimSpace(raw)
	cleaned = strings.TrimPrefix(cleaned, "```json")
	cleaned = strings.TrimPrefix(cleaned, "```")
	cleaned = strings.TrimSuffix(cleaned, "```")
	cleaned = strings.TrimSpace(cleaned)

	var p filterPayload
	if err := json.Unmarshal([]byte(cleaned), &p); err != nil {
		return filterPayload{}, false, err
	}
	return p, p.Match, nil
}
