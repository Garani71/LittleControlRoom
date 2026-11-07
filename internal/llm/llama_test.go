package llm

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestFetchLlamaServerMetadata(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/props":
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{
				"default_generation_settings": {
					"params": {
						"reasoning_format": "none",
						"reasoning_in_content": false
					},
					"n_ctx": 81408
				},
				"chat_template_caps": {
					"supports_reasoning_effort": true,
					"reasoning_effort_levels": ["low", "medium", "xhigh"],
					"supports_preserve_reasoning": true,
					"supports_tools": true
				},
				"model_alias": "..\\models\\Qwen3.8-27B\\model.gguf"
			}`))
		case "/v1/models":
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{
				"object": "list",
				"data": [
					{
						"id": "..\\models\\hauhaucs\\Qwen3.8-27B-Uncensored\\Qwen3.8-27B-Uncensored-HauhauCS-Aggressive-Q2_K_P.gguf",
						"meta": {
							"n_ctx": 81408,
							"n_params": 27320697856
						}
					}
				]
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	meta, err := FetchLlamaServerMetadata(ctx, server.URL, "", 2*time.Second)
	if err != nil {
		t.Fatalf("FetchLlamaServerMetadata failed: %v", err)
	}

	if len(meta.Models) != 1 {
		t.Fatalf("expected 1 model, got %d", len(meta.Models))
	}

	expectedID := "..\\models\\hauhaucs\\Qwen3.8-27B-Uncensored\\Qwen3.8-27B-Uncensored-HauhauCS-Aggressive-Q2_K_P.gguf"
	if meta.Models[0].ID != expectedID {
		t.Errorf("expected model ID %s, got %s", expectedID, meta.Models[0].ID)
	}

	if meta.Models[0].ContextWindow != 81408 {
		t.Errorf("expected context window 81408, got %d", meta.Models[0].ContextWindow)
	}

	if !meta.SupportsReasoning {
		t.Errorf("expected SupportsReasoning to be true")
	}

	if len(meta.ReasoningLevels) != 3 {
		t.Fatalf("expected 3 reasoning levels, got %d", len(meta.ReasoningLevels))
	}

	summary := FormatLlamaModelSummary(meta.Models[0].ID, meta)
	expectedSummary := "Qwen3.8-27B-Uncensored-HauhauCS-Aggressive-Q2_K_P (81.4k ctx, reasoning: low/medium/xhigh)"
	if summary != expectedSummary {
		t.Errorf("expected summary %q, got %q", expectedSummary, summary)
	}
}

func TestFormatLlamaModelDisplayName(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{
			input: `..\models\hauhaucs\Qwen3.8-27B-Uncensored\Qwen3.8-27B.gguf`,
			want:  "Qwen3.8-27B",
		},
		{
			input: `/path/to/llama-3.3-70b-instruct.gguf`,
			want:  "llama-3.3-70b-instruct",
		},
		{
			input: "simple-model-name",
			want:  "simple-model-name",
		},
	}

	for _, tt := range tests {
		got := FormatLlamaModelDisplayName(tt.input)
		if got != tt.want {
			t.Errorf("FormatLlamaModelDisplayName(%q) = %q, want %q", tt.input, got, tt.want)
		}
	}
}
