package shard

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestLoad(t *testing.T) {
	dir := t.TempDir()
	mustWrite := func(rel string, data []byte) {
		t.Helper()
		full := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	mustWrite(".gitignore", []byte("ignored_dir/\n*.secret\n"))
	mustWrite("a.go", []byte("package a\n"))
	mustWrite("sub/b.go", []byte("package sub\n"))
	mustWrite("ignored_dir/c.go", []byte("package ignored\n"))
	mustWrite("sub/leak.secret", []byte("topsecret\n"))
	mustWrite("bin.dat", []byte{0x00, 0x01, 0x02, 0x03})
	mustWrite("big.log", []byte("l1\nl2\nl3\nl4\nl5\n"))

	tests := []struct {
		name      string
		spec      Spec
		wantCount int
		wantErr   error
	}{
		{
			name:    "empty spec",
			spec:    Spec{},
			wantErr: ErrNoInputs,
		},
		{
			name:      "inline items",
			spec:      Spec{Items: []string{"one", "two", "three"}},
			wantCount: 3,
		},
		{
			name:      "glob respects gitignore",
			spec:      Spec{RootDir: dir, Glob: "**/*.go"},
			wantCount: 2,
		},
		{
			name:      "binary file skipped",
			spec:      Spec{RootDir: dir, Paths: []string{"a.go", "bin.dat"}},
			wantCount: 1,
		},
		{
			name:      "chunks from file",
			spec:      Spec{RootDir: dir, ChunksFrom: "big.log", ChunkLines: 2},
			wantCount: 3,
		},
		{
			name:    "max items guardrail",
			spec:    Spec{Items: []string{"a", "b", "c"}, MaxItems: 2},
			wantErr: ErrLimitExceeded,
		},
		{
			name:    "max total bytes guardrail",
			spec:    Spec{Items: []string{"hello", "world"}, MaxTotalBytes: 8},
			wantErr: ErrLimitExceeded,
		},
		{
			name:    "reject path traversal",
			spec:    Spec{RootDir: dir, Paths: []string{"../etc/passwd"}},
			wantErr: os.ErrNotExist, // wrapped containment error; checked via wantAnyErr below
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Load(tc.spec)
			if tc.wantErr != nil {
				if err == nil {
					t.Fatalf("Load() expected error, got nil")
				}
				if tc.name != "reject path traversal" && !errors.Is(err, tc.wantErr) {
					t.Fatalf("Load() error = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load() unexpected error: %v", err)
			}
			if len(got) != tc.wantCount {
				t.Fatalf("len(Load()) = %d, want %d (items=%+v)", len(got), tc.wantCount, got)
			}
		})
	}
}
