package llm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientComplete(t *testing.T) {
	tests := []struct {
		name          string
		status        int
		body          string
		req           Request
		wantText      string
		wantErr       bool
		wantRetryable bool
	}{
		{
			name:     "success",
			status:   http.StatusOK,
			body:     `{"choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":10,"completion_tokens":2}}`,
			req:      Request{Model: "z-ai/glm-5.3-flash", Prompt: "hi", JSONMode: true},
			wantText: "ok",
		},
		{
			name:          "rate limit is retryable",
			status:        http.StatusTooManyRequests,
			body:          `{"error":"slow down"}`,
			req:           Request{Model: "z-ai/glm-5.3-flash", Prompt: "hi"},
			wantErr:       true,
			wantRetryable: true,
		},
		{
			name:          "bad request is not retryable",
			status:        http.StatusBadRequest,
			body:          `{"error":"invalid model"}`,
			req:           Request{Model: "bad", Prompt: "hi"},
			wantErr:       true,
			wantRetryable: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer test-key" {
					t.Errorf("Authorization = %q, want Bearer test-key", r.Header.Get("Authorization"))
				}
				var got chatRequest
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
					t.Fatalf("decode body: %v", err)
				}
				if tc.req.JSONMode && (got.ResponseFormat == nil || got.ResponseFormat.Type != "json_object") {
					t.Errorf("expected json_object response_format, got %+v", got.ResponseFormat)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			c := NewClient(srv.URL, "test-key", srv.Client())
			resp, err := c.Complete(context.Background(), tc.req)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if got := IsRetryable(err); got != tc.wantRetryable {
					t.Fatalf("IsRetryable() = %v, want %v (err=%v)", got, tc.wantRetryable, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if resp.Text != tc.wantText {
				t.Fatalf("Text = %q, want %q", resp.Text, tc.wantText)
			}
		})
	}
}
