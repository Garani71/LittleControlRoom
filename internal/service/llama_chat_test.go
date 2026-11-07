package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"lcroom/internal/config"
	"lcroom/internal/lcagent/modeladapter"
	"lcroom/internal/llm"
	"lcroom/internal/modelcatalog"
)

func TestLlamaChatAutoSelectsFirstModelFromConfiguredServerRoot(t *testing.T) {
	t.Setenv("LCROOM_BOSS_MODEL", "")
	const modelName = "local-model.gguf"
	gotRequest := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/v1/models" {
			_, _ = w.Write([]byte(`{"data":[{"id":"local-model.gguf"},{"id":"secondary-model.gguf"}]}`))
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
			t.Errorf("request = %s %q, want POST /v1/chat/completions", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		var request struct {
			Model           string `json:"model"`
			ReasoningEffort string `json:"reasoning_effort"`
			Reasoning       any    `json:"reasoning"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if request.Model != modelName {
			t.Errorf("request model = %q, want %q", request.Model, modelName)
		}
		if request.ReasoningEffort != "" || request.Reasoning != nil {
			t.Errorf("reasoning fields = effort %q, reasoning %#v, want template default with no explicit effort", request.ReasoningEffort, request.Reasoning)
		}
		gotRequest <- struct{}{}
		_, _ = w.Write([]byte(`{"model":"local-model.gguf","choices":[{"message":{"role":"assistant","content":"ready"},"finish_reason":"stop"}]}`))
	}))
	defer server.Close()

	cfg := config.Default()
	svc := &Service{cfg: cfg, bossChatUsageTracker: llm.NewUsageTracker()}
	settings := config.EditableSettingsFromAppConfig(cfg)
	settings.BossChatBackend = config.AIBackendLlama
	// Auto leaves the configured model blank. Chat should discover the first
	// server model on its worker path, using the URL saved in settings.
	settings.LlamaBaseURL = server.URL
	if err := svc.ApplyEditableSettings(settings); err != nil {
		t.Fatalf("ApplyEditableSettings() error = %v", err)
	}
	if got := svc.Config().LlamaBaseURL; got != server.URL {
		t.Fatalf("service llama base URL = %q, want %q", got, server.URL)
	}

	conversation, selectedModel, provider, backend, err := svc.NewBossConversationModel()
	if err != nil {
		t.Fatalf("NewBossConversationModel() error = %v", err)
	}
	if conversation == nil {
		t.Fatal("NewBossConversationModel() returned nil model")
	}
	if selectedModel != "" || conversation.Model() != "" {
		t.Fatalf("auto model before discovery = selected %q, adapter %q, want blank", selectedModel, conversation.Model())
	}
	if provider != modelcatalog.ProviderLlama || backend != config.AIBackendLlama {
		t.Fatalf("conversation route = %q/%q, want %q/%q", provider, backend, modelcatalog.ProviderLlama, config.AIBackendLlama)
	}

	completion, err := conversation.CompleteWithOptions(context.Background(), []modeladapter.Message{{Role: "user", Content: "hello"}}, nil, modeladapter.CompletionOptions{
		ReasoningEffort: "high",
	})
	if err != nil {
		t.Fatalf("CompleteWithOptions() error = %v", err)
	}
	if completion.Message.Content != "ready" {
		t.Fatalf("completion content = %q, want ready", completion.Message.Content)
	}
	if conversation.Model() != modelName {
		t.Fatalf("adapter model after discovery = %q, want %q", conversation.Model(), modelName)
	}
	select {
	case <-gotRequest:
	default:
		t.Fatal("llama server did not receive a chat request")
	}
}

func TestApplyEditableSettingsCopiesLlamaConnectionAndModel(t *testing.T) {
	cfg := config.Default()
	svc := &Service{cfg: cfg}
	settings := config.EditableSettingsFromAppConfig(cfg)
	settings.BossChatBackend = config.AIBackendLlama
	settings.LlamaBaseURL = "http://llama.example:9931"
	settings.LlamaAPIKey = "local-key"
	settings.LlamaModel = "explicit-model.gguf"

	if !editableSettingsRequireAIClientRefresh(cfg, settings) {
		t.Fatal("LLaMA setting changes should request AI client refresh")
	}
	if err := svc.ApplyEditableSettings(settings); err != nil {
		t.Fatalf("ApplyEditableSettings() error = %v", err)
	}

	got := svc.Config()
	if got.LlamaBaseURL != settings.LlamaBaseURL || got.LlamaAPIKey != settings.LlamaAPIKey || got.LlamaModel != settings.LlamaModel {
		t.Fatalf("applied llama config = %q/%q/%q, want %q/%q/%q",
			got.LlamaBaseURL, got.LlamaAPIKey, got.LlamaModel,
			settings.LlamaBaseURL, settings.LlamaAPIKey, settings.LlamaModel)
	}
}

func TestLlamaChatUsesExplicitModelFromAppliedSettings(t *testing.T) {
	t.Setenv("LCROOM_BOSS_MODEL", "")
	const modelName = "explicit-model.gguf"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
			t.Errorf("request = %s %q, want POST /v1/chat/completions", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		var request struct {
			Model string `json:"model"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if request.Model != modelName {
			t.Errorf("request model = %q, want %q", request.Model, modelName)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"model":"explicit-model.gguf","choices":[{"message":{"role":"assistant","content":"ready"},"finish_reason":"stop"}]}`))
	}))
	defer server.Close()

	cfg := config.Default()
	svc := &Service{cfg: cfg, bossChatUsageTracker: llm.NewUsageTracker()}
	settings := config.EditableSettingsFromAppConfig(cfg)
	settings.BossChatBackend = config.AIBackendLlama
	settings.LlamaBaseURL = server.URL
	settings.LlamaModel = modelName
	if err := svc.ApplyEditableSettings(settings); err != nil {
		t.Fatalf("ApplyEditableSettings() error = %v", err)
	}

	conversation, selectedModel, _, _, err := svc.NewBossConversationModel()
	if err != nil {
		t.Fatalf("NewBossConversationModel() error = %v", err)
	}
	if selectedModel != modelName || conversation.Model() != modelName {
		t.Fatalf("selected/adapter model = %q/%q, want %q", selectedModel, conversation.Model(), modelName)
	}
	completion, err := conversation.CompleteWithOptions(context.Background(), []modeladapter.Message{{Role: "user", Content: "hello"}}, nil, modeladapter.CompletionOptions{})
	if err != nil {
		t.Fatalf("CompleteWithOptions() error = %v", err)
	}
	if completion.Message.Content != "ready" {
		t.Fatalf("completion content = %q, want ready", completion.Message.Content)
	}
}
