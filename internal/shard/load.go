// Package shard loads and normalizes fan-out inputs from inline items,
// file paths, globs, or chunked files while enforcing safety guardrails.
package shard

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const (
	// DefaultMaxItems caps how many shards a single invocation may produce.
	DefaultMaxItems = 256
	// DefaultMaxTotalBytes caps total input bytes loaded across all shards.
	DefaultMaxTotalBytes = 10 << 20 // 10 MiB
	// DefaultMaxBytesPerFile caps bytes read from any single file.
	DefaultMaxBytesPerFile = 512 << 10 // 512 KiB
	// DefaultChunkLines is the default line count per chunk for ChunksFrom.
	DefaultChunkLines = 200
)

var (
	// ErrNoInputs is returned when no items, paths, glob, or chunk source is given.
	ErrNoInputs = errors.New("no inputs provided (set items, paths, glob, or chunks_from)")
	// ErrLimitExceeded is returned when an input exceeds MaxItems or MaxTotalBytes.
	ErrLimitExceeded = errors.New("input limit exceeded")
)

// Item is a single unit of work passed to a map or filter shard.
type Item struct {
	Index   int    `json:"index"`
	Label   string `json:"label"`
	Content string `json:"content"`
}

// Spec describes where to load shard items from and the safety limits to apply.
type Spec struct {
	Items           []string `json:"items,omitempty"`
	Paths           []string `json:"paths,omitempty"`
	Glob            string   `json:"glob,omitempty"`
	ChunksFrom      string   `json:"chunks_from,omitempty"`
	ChunkLines      int      `json:"chunk_lines,omitempty"`
	MaxItems        int      `json:"max_items,omitempty"`
	MaxTotalBytes   int      `json:"max_total_bytes,omitempty"`
	MaxBytesPerFile int      `json:"max_bytes_per_file,omitempty"`
	RootDir         string   `json:"root_dir,omitempty"`
	AllowAbsPaths   bool     `json:"-"`
}

func (s Spec) withDefaults() Spec {
	if s.ChunkLines <= 0 {
		s.ChunkLines = DefaultChunkLines
	}
	if s.MaxItems <= 0 {
		s.MaxItems = DefaultMaxItems
	}
	if s.MaxTotalBytes <= 0 {
		s.MaxTotalBytes = DefaultMaxTotalBytes
	}
	if s.MaxBytesPerFile <= 0 {
		s.MaxBytesPerFile = DefaultMaxBytesPerFile
	}
	if s.RootDir == "" {
		s.RootDir = "."
	}
	return s
}

// Load resolves all configured input sources into an ordered slice of Items.
func Load(spec Spec) ([]Item, error) {
	spec = spec.withDefaults()
	if len(spec.Items) == 0 && len(spec.Paths) == 0 && spec.Glob == "" && spec.ChunksFrom == "" {
		return nil, ErrNoInputs
	}

	var items []Item
	totalBytes := 0

	appendItem := func(label, content string) error {
		if len(items) >= spec.MaxItems {
			return fmt.Errorf("%w: max_items=%d reached", ErrLimitExceeded, spec.MaxItems)
		}
		if totalBytes+len(content) > spec.MaxTotalBytes {
			return fmt.Errorf("%w: max_total_bytes=%d exceeded", ErrLimitExceeded, spec.MaxTotalBytes)
		}
		items = append(items, Item{
			Index:   len(items),
			Label:   label,
			Content: content,
		})
		totalBytes += len(content)
		return nil
	}

	for i, raw := range spec.Items {
		if err := appendItem(fmt.Sprintf("item-%d", i), raw); err != nil {
			return nil, err
		}
	}

	for _, p := range spec.Paths {
		resolved, err := resolveContainedPath(spec.RootDir, p, spec.AllowAbsPaths)
		if err != nil {
			return nil, fmt.Errorf("path %s: %w", p, err)
		}
		content, ok, err := readTextFile(resolved, spec.MaxBytesPerFile)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", p, err)
		}
		if !ok {
			continue
		}
		if err := appendItem(p, content); err != nil {
			return nil, err
		}
	}

	if spec.Glob != "" {
		matched, err := matchGlob(spec.RootDir, spec.Glob)
		if err != nil {
			return nil, fmt.Errorf("glob %q: %w", spec.Glob, err)
		}
		for _, rel := range matched {
			full := filepath.Join(spec.RootDir, rel)
			content, ok, err := readTextFile(full, spec.MaxBytesPerFile)
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", rel, err)
			}
			if !ok {
				continue
			}
			if err := appendItem(rel, content); err != nil {
				return nil, err
			}
		}
	}

	if spec.ChunksFrom != "" {
		resolved, err := resolveContainedPath(spec.RootDir, spec.ChunksFrom, spec.AllowAbsPaths)
		if err != nil {
			return nil, fmt.Errorf("chunks_from %s: %w", spec.ChunksFrom, err)
		}
		chunks, err := readFileChunks(resolved, spec.ChunkLines, spec.MaxBytesPerFile)
		if err != nil {
			return nil, fmt.Errorf("chunk %s: %w", spec.ChunksFrom, err)
		}
		for _, ch := range chunks {
			if err := appendItem(ch.label, ch.content); err != nil {
				return nil, err
			}
		}
	}

	if len(items) == 0 {
		return nil, fmt.Errorf("%w: matched 0 non-empty text items", ErrNoInputs)
	}
	return items, nil
}

// resolveContainedPath ensures p resolves within root unless allowAbs is true.
func resolveContainedPath(root, p string, allowAbs bool) (string, error) {
	if filepath.IsAbs(p) {
		if allowAbs {
			return filepath.Clean(p), nil
		}
		return "", errors.New("absolute paths are not allowed")
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	if realRoot, err := filepath.EvalSymlinks(absRoot); err == nil {
		absRoot = realRoot
	}
	joined := filepath.Clean(filepath.Join(absRoot, p))
	rel, err := filepath.Rel(absRoot, joined)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", errors.New("path escapes root directory")
	}
	if realTarget, err := filepath.EvalSymlinks(joined); err == nil {
		realRel, err := filepath.Rel(absRoot, realTarget)
		if err != nil || realRel == ".." || strings.HasPrefix(realRel, ".."+string(filepath.Separator)) {
			return "", errors.New("symlink escapes root directory")
		}
		return realTarget, nil
	}
	return joined, nil
}

func readTextFile(path string, maxBytes int) (string, bool, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", false, err
	}
	if info.IsDir() {
		return "", false, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return "", false, err
	}
	defer f.Close()

	buf := make([]byte, maxBytes+1)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return "", false, err
	}
	data := buf[:n]
	if isBinary(data) {
		return "", false, nil
	}
	if n > maxBytes {
		data = append(data[:maxBytes], []byte("\n...[truncated]")...)
	}
	return string(data), true, nil
}

type chunk struct {
	label   string
	content string
}

func readFileChunks(path string, linesPerChunk, maxBytesPerChunk int) ([]chunk, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var chunks []chunk
	var sb strings.Builder
	startLine := 1
	lineCount := 0
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), maxBytesPerChunk)

	flush := func(endLine int) {
		if sb.Len() == 0 {
			return
		}
		chunks = append(chunks, chunk{
			label:   fmt.Sprintf("%s:%d-%d", filepath.Base(path), startLine, endLine),
			content: sb.String(),
		})
		sb.Reset()
		startLine = endLine + 1
		lineCount = 0
	}

	curLine := 0
	for scanner.Scan() {
		curLine++
		line := scanner.Text()
		if sb.Len()+len(line)+1 > maxBytesPerChunk && sb.Len() > 0 {
			flush(curLine - 1)
		}
		sb.WriteString(line)
		sb.WriteByte('\n')
		lineCount++
		if lineCount >= linesPerChunk {
			flush(curLine)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	flush(curLine)
	return chunks, nil
}

func isBinary(b []byte) bool {
	limit := len(b)
	if limit > 512 {
		limit = 512
	}
	return bytes.IndexByte(b[:limit], 0) >= 0
}

func matchGlob(root, pattern string) ([]string, error) {
	ignores := loadGitignore(root)
	pattern = filepath.ToSlash(strings.TrimPrefix(pattern, "./"))

	var matches []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rel == "." {
			return nil
		}
		if d.IsDir() {
			if shouldSkipDir(d.Name(), rel, ignores) {
				return filepath.SkipDir
			}
			return nil
		}
		if isIgnored(d.Name(), rel, ignores) {
			return nil
		}
		ok, err := matchDoubleStar(pattern, rel)
		if err != nil {
			return err
		}
		if ok {
			matches = append(matches, rel)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(matches)
	return matches, nil
}

func shouldSkipDir(name, rel string, ignores []string) bool {
	switch name {
	case ".git", "node_modules", "vendor":
		return true
	}
	return isIgnored(name, rel, ignores)
}

func loadGitignore(root string) []string {
	data, err := os.ReadFile(filepath.Join(root, ".gitignore"))
	if err != nil {
		return nil
	}
	var patterns []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "!") {
			continue
		}
		patterns = append(patterns, strings.TrimSuffix(strings.TrimPrefix(line, "/"), "/"))
	}
	return patterns
}

func isIgnored(name, rel string, patterns []string) bool {
	for _, p := range patterns {
		if ok, _ := filepath.Match(p, name); ok {
			return true
		}
		if ok, _ := filepath.Match(p, rel); ok {
			return true
		}
	}
	return false
}

// matchDoubleStar supports patterns containing "**" (e.g. "internal/**/*.go").
func matchDoubleStar(pattern, target string) (bool, error) {
	if !strings.Contains(pattern, "**") {
		return filepath.Match(pattern, target)
	}
	parts := strings.Split(pattern, "**")
	if len(parts) > 2 {
		// Fallback: suffix match on the last segment for multi-** patterns.
		last := strings.TrimPrefix(parts[len(parts)-1], "/")
		if last == "" {
			return true, nil
		}
		return filepath.Match(last, filepath.Base(target))
	}
	prefix := strings.TrimSuffix(parts[0], "/")
	suffix := strings.TrimPrefix(parts[1], "/")
	if prefix != "" && !strings.HasPrefix(target, prefix+"/") && target != prefix {
		return false, nil
	}
	if suffix == "" {
		return true, nil
	}
	rest := strings.TrimPrefix(target, prefix)
	rest = strings.TrimPrefix(rest, "/")
	if ok, _ := filepath.Match(suffix, rest); ok {
		return true, nil
	}
	return filepath.Match(suffix, filepath.Base(rest))
}
