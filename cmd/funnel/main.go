// Command funnel runs the funnel MCP server or CLI map-reduce commands.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Lobarr/funnel/internal/engine"
	"github.com/Lobarr/funnel/internal/llm"
	"github.com/Lobarr/funnel/internal/server"
	"github.com/Lobarr/funnel/internal/shard"
	"github.com/Lobarr/funnel/internal/telemetry"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const version = "v0.1.0"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(2)
	}

	telemetry.InitLogger(slog.LevelWarn)
	shutOTel, err := telemetry.Init(context.Background(), "funnel", version)
	if err != nil {
		slog.Warn("telemetry init failed", "error", err)
	} else {
		defer func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = shutOTel(shutCtx)
		}()
	}

	switch os.Args[1] {
	case "mcp":
		err = runMCP(os.Args[2:])
	case "map-reduce":
		err = runMapReduce(os.Args[2:])
	case "map":
		err = runMap(os.Args[2:])
	case "filter":
		err = runFilter(os.Args[2:])
	case "version", "--version", "-v":
		fmt.Println("funnel", version)
		return
	case "help", "--help", "-h":
		printUsage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", os.Args[1])
		printUsage()
		os.Exit(2)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "funnel: %v\n", err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Fprint(os.Stderr, `funnel — out-of-band map-reduce MCP & CLI for AI agents

Usage:
  funnel mcp [--http :8080]          Start MCP server (stdio by default, or Streamable HTTP)
  funnel map-reduce [flags]          Run parallel map + reduce across items/files/stdin
  funnel map [flags]                 Run parallel map only
  funnel filter [flags]              Run parallel yes/no predicate filter
  funnel version                     Print version

Environment:
  FUNNEL_AGENT      Agent preset (pi, claude, codex, opencode) or custom CLI; auto-detected if no API key is set
  FUNNEL_BASE_URL   OpenAI-compatible base URL (fallback: OPENAI_BASE_URL, default: OpenRouter)
  FUNNEL_API_KEY    Bearer token (fallbacks: OPENAI_API_KEY, OPENROUTER_API_KEY)
  FUNNEL_MAP_MODEL  Default model for map/filter shards
  FUNNEL_REDUCE_MODEL Default model for reduce step
`)
}

var agentPresets = map[string]string{
	"pi":       "pi -p --no-session --no-tools -ne -ns -np --no-themes -nc --model {{model}}",
	"claude":   "claude -p --model {{model}}",
	"codex":    "codex exec --model {{model}}",
	"opencode": "opencode run --model {{model}}",
}

func detectAgent() string {
	for _, name := range []string{"pi", "claude", "codex", "opencode"} {
		if _, err := exec.LookPath(name); err == nil {
			return name
		}
	}
	return ""
}

func newEngineAndConfig(agent string) (*engine.Engine, server.Config, error) {
	if agent == "" {
		agent = envOr("FUNNEL_AGENT", os.Getenv("FUNNEL_RUNNER"))
	}
	baseURL := envOr("FUNNEL_BASE_URL", os.Getenv("OPENAI_BASE_URL"))
	apiKey := envOr("FUNNEL_API_KEY", envOr("OPENAI_API_KEY", os.Getenv("OPENROUTER_API_KEY")))

	if agent == "" && apiKey == "" && baseURL == "" {
		agent = detectAgent()
	}

	var completer engine.Completer
	defaultMapModel := os.Getenv("FUNNEL_MAP_MODEL")
	if agent != "" {
		if preset, ok := agentPresets[strings.ToLower(strings.TrimSpace(agent))]; ok {
			agent = preset
		}
		r, err := llm.NewRunner(agent)
		if err != nil {
			return nil, server.Config{}, err
		}
		completer = r
		if defaultMapModel == "" {
			defaultMapModel = "agent"
		}
	} else {
		completer = llm.NewClient(baseURL, apiKey, nil)
	}
	cfg := server.Config{
		Version:            version,
		DefaultMapModel:    defaultMapModel,
		DefaultReduceModel: os.Getenv("FUNNEL_REDUCE_MODEL"),
	}
	return engine.New(completer), cfg, nil
}

func runMCP(args []string) error {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	httpAddr := fs.String("http", "", "Listen address for Streamable HTTP MCP (e.g. :8080); empty uses stdio")
	agent := fs.String("agent", "", "Agent preset (pi, claude, codex, opencode) or custom CLI command")
	mapModel := fs.String("map-model", "", "Default map model (overrides FUNNEL_MAP_MODEL)")
	reduceModel := fs.String("reduce-model", "", "Default reduce model (overrides FUNNEL_REDUCE_MODEL)")
	rootDir := fs.String("root", ".", "Root directory for glob/path inputs")
	if err := fs.Parse(args); err != nil {
		return err
	}

	eng, cfg, err := newEngineAndConfig(*agent)
	if err != nil {
		return err
	}
	if *mapModel != "" {
		cfg.DefaultMapModel = *mapModel
	}
	if *reduceModel != "" {
		cfg.DefaultReduceModel = *reduceModel
	}
	cfg.RootDir = *rootDir

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	srv := server.New(eng, cfg)
	if *httpAddr == "" {
		return srv.Run(ctx, &mcp.StdioTransport{})
	}
	telemetry.InitLogger(slog.LevelInfo)

	mcpHandler := mcp.NewStreamableHTTPHandler(func(_ *http.Request) *mcp.Server {
		return srv
	}, nil)
	mux := http.NewServeMux()
	mux.Handle("/metrics", telemetry.MetricsHandler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	mux.Handle("/", mcpHandler)

	httpSrv := &http.Server{
		Addr:              *httpAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
	}()

	slog.Info("funnel MCP listening", "addr", *httpAddr, "transport", "streamable_http")
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

type commonFlags struct {
	glob            string
	paths           string
	chunksFrom      string
	chunkLines      int
	runner          string
	model           string
	reduceModel     string
	concurrency     int
	retries         int
	timeoutSec      int
	maxReduceTokens int
	maxItems        int
	maxTotalBytes   int
	onError         string
	jsonOut         bool
}

func addCommonFlags(fs *flag.FlagSet, c *commonFlags) {
	fs.StringVar(&c.glob, "glob", "", "Glob pattern (supports **, respects .gitignore)")
	fs.StringVar(&c.paths, "paths", "", "Comma-separated file paths")
	fs.StringVar(&c.chunksFrom, "chunks-from", "", "Split a single file into line chunks")
	fs.IntVar(&c.chunkLines, "chunk-lines", shard.DefaultChunkLines, "Lines per chunk")
	fs.StringVar(&c.runner, "agent", "", "Agent preset (pi, claude, codex, opencode) or custom CLI command")
	fs.StringVar(&c.model, "model", os.Getenv("FUNNEL_MAP_MODEL"), "Model ID for map/filter shards")
	fs.StringVar(&c.reduceModel, "reduce-model", os.Getenv("FUNNEL_REDUCE_MODEL"), "Model ID for reduce step")
	fs.IntVar(&c.concurrency, "concurrency", engine.DefaultConcurrency, "Max parallel workers (capped at 32)")
	fs.IntVar(&c.retries, "retries", engine.DefaultRetries, "Retries per shard (capped at 5)")
	fs.IntVar(&c.timeoutSec, "timeout", 60, "Per-shard timeout in seconds (capped at 600)")
	fs.IntVar(&c.maxReduceTokens, "max-reduce-tokens", engine.DefaultMaxReduceTokens, "Token budget before automatic tree-reduction")
	fs.IntVar(&c.maxItems, "max-items", shard.DefaultMaxItems, "Max items/files allowed")
	fs.IntVar(&c.maxTotalBytes, "max-total-bytes", shard.DefaultMaxTotalBytes, "Max total input bytes allowed")
	fs.StringVar(&c.onError, "on-error", string(engine.BestEffort), "Failure policy: best_effort or fail_fast")
	fs.BoolVar(&c.jsonOut, "json", false, "Emit full JSON output with stats")
}

func loadCLIItems(c commonFlags, positional []string) ([]shard.Item, error) {
	var paths []string
	if c.paths != "" {
		for _, p := range strings.Split(c.paths, ",") {
			if p = strings.TrimSpace(p); p != "" {
				paths = append(paths, p)
			}
		}
	}
	items := append([]string(nil), positional...)
	if len(items) == 0 && len(paths) == 0 && c.glob == "" && c.chunksFrom == "" {
		// Read lines from stdin if piped.
		if stat, err := os.Stdin.Stat(); err == nil && (stat.Mode()&os.ModeCharDevice) == 0 {
			scanner := bufio.NewScanner(os.Stdin)
			for scanner.Scan() {
				if line := strings.TrimSpace(scanner.Text()); line != "" {
					items = append(items, line)
				}
			}
			if err := scanner.Err(); err != nil {
				return nil, err
			}
		}
	}
	return shard.Load(shard.Spec{
		Items:         items,
		Paths:         paths,
		Glob:          c.glob,
		ChunksFrom:    c.chunksFrom,
		ChunkLines:    c.chunkLines,
		MaxItems:      c.maxItems,
		MaxTotalBytes: c.maxTotalBytes,
		AllowAbsPaths: true,
	})
}

func runMapReduce(args []string) error {
	fs := flag.NewFlagSet("map-reduce", flag.ContinueOnError)
	var c commonFlags
	addCommonFlags(fs, &c)
	mapPrompt := fs.String("map", "", "Map prompt (required)")
	reducePrompt := fs.String("reduce", "", "Reduce prompt (required)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	items, err := loadCLIItems(c, fs.Args())
	if err != nil {
		return err
	}
	eng, cfg, err := newEngineAndConfig(c.runner)
	if err != nil {
		return err
	}
	mapModel := c.model
	if mapModel == "" {
		mapModel = cfg.DefaultMapModel
	}
	res, err := eng.MapReduce(context.Background(), items, engine.Options{
		MapPrompt:       *mapPrompt,
		ReducePrompt:    *reducePrompt,
		MapModel:        mapModel,
		ReduceModel:     c.reduceModel,
		Concurrency:     c.concurrency,
		Retries:         c.retries,
		ShardTimeout:    time.Duration(c.timeoutSec) * time.Second,
		MaxReduceTokens: c.maxReduceTokens,
		OnError:         engine.ErrorPolicy(c.onError),
	})
	if err != nil {
		return err
	}
	if c.jsonOut {
		res.Raw = nil
		return printJSON(res)
	}
	fmt.Println(res.Result)
	fmt.Fprintf(os.Stderr, "\n[%d/%d shards · %dms · ~%d tokens kept out of context]\n",
		res.Stats.Succeeded, res.Stats.TotalItems, res.Stats.DurationMS, res.Stats.KeptOutOfContextTokens)
	return nil
}

func runMap(args []string) error {
	fs := flag.NewFlagSet("map", flag.ContinueOnError)
	var c commonFlags
	addCommonFlags(fs, &c)
	mapPrompt := fs.String("map", "", "Map prompt (required)")
	jsonMode := fs.Bool("json-mode", false, "Request JSON object output from each shard")
	if err := fs.Parse(args); err != nil {
		return err
	}
	items, err := loadCLIItems(c, fs.Args())
	if err != nil {
		return err
	}
	eng, cfg, err := newEngineAndConfig(c.runner)
	if err != nil {
		return err
	}
	mapModel := c.model
	if mapModel == "" {
		mapModel = cfg.DefaultMapModel
	}
	res, err := eng.Map(context.Background(), items, engine.Options{
		MapPrompt:    *mapPrompt,
		MapModel:     mapModel,
		Concurrency:  c.concurrency,
		Retries:      c.retries,
		ShardTimeout: time.Duration(c.timeoutSec) * time.Second,
		JSONMode:     *jsonMode,
		OnError:      engine.ErrorPolicy(c.onError),
	})
	if err != nil {
		return err
	}
	return printJSON(res)
}

func runFilter(args []string) error {
	fs := flag.NewFlagSet("filter", flag.ContinueOnError)
	var c commonFlags
	addCommonFlags(fs, &c)
	predPrompt := fs.String("predicate", "", "Yes/no predicate prompt (required)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	items, err := loadCLIItems(c, fs.Args())
	if err != nil {
		return err
	}
	eng, cfg, err := newEngineAndConfig(c.runner)
	if err != nil {
		return err
	}
	mapModel := c.model
	if mapModel == "" {
		mapModel = cfg.DefaultMapModel
	}
	res, err := eng.Filter(context.Background(), items, engine.Options{
		PredicatePrompt: *predPrompt,
		MapModel:        mapModel,
		Concurrency:     c.concurrency,
		Retries:         c.retries,
		ShardTimeout:    time.Duration(c.timeoutSec) * time.Second,
	})
	if err != nil {
		return err
	}
	if c.jsonOut {
		return printJSON(res)
	}
	for _, m := range res.Matches {
		fmt.Printf("%s\t%s\n", m.Label, m.Reason)
	}
	return nil
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
