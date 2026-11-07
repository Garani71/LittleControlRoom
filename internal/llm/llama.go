package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"time"
)

const DefaultLlamaBaseURL = "http://127.0.0.1:9931"

// LlamaModelInfo holds per-model capabilities discovered from llama.cpp / llama serve.
type LlamaModelInfo struct {
	ID                string   `json:"id"`
	DisplayName       string   `json:"display_name"`
	ContextWindow     int64    `json:"context_window"`
	SupportsReasoning bool     `json:"supports_reasoning"`
	ReasoningLevels   []string `json:"reasoning_levels"`
}

// LlamaServerProps represents the response from the llama-server /props endpoint.
type LlamaServerProps struct {
	DefaultGenerationSettings struct {
		Params struct {
			ReasoningFormat    string `json:"reasoning_format"`
			ReasoningInContent bool   `json:"reasoning_in_content"`
		} `json:"params"`
		NCtx int64 `json:"n_ctx"`
	} `json:"default_generation_settings"`
	ChatTemplateCaps struct {
		SupportsReasoningEffort bool     `json:"supports_reasoning_effort"`
		SupportsPreserveReason  bool     `json:"supports_preserve_reasoning"`
		ReasoningEffortLevels   []string `json:"reasoning_effort_levels"`
		SupportsTools           bool     `json:"supports_tools"`
	} `json:"chat_template_caps"`
	ModelAlias string `json:"model_alias"`
	ModelPath  string `json:"model_path"`
	ModelFtype string `json:"model_ftype"`
}

// LlamaServerMetadata aggregates discovery information from both /props and /v1/models.
type LlamaServerMetadata struct {
	Models            []LlamaModelInfo `json:"models"`
	ActiveModel       string           `json:"active_model"`
	ContextWindow     int64            `json:"context_window"`
	SupportsReasoning bool             `json:"supports_reasoning"`
	ReasoningLevels   []string         `json:"reasoning_levels"`
	ModelAlias        string           `json:"model_alias"`
}

// LlamaOpenAIBaseURL ensures the base URL has a trailing /v1 for OpenAI-compatible endpoints.
func LlamaOpenAIBaseURL(baseURL string) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return DefaultLlamaBaseURL + "/v1"
	}
	if strings.HasSuffix(base, "/v1") {
		return base
	}
	return base + "/v1"
}

// LlamaNativeBaseURL strips /v1 to target root endpoints such as /props.
func LlamaNativeBaseURL(baseURL string) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return DefaultLlamaBaseURL
	}
	if strings.HasSuffix(base, "/v1") {
		base = strings.TrimRight(strings.TrimSuffix(base, "/v1"), "/")
	}
	if base == "" {
		return DefaultLlamaBaseURL
	}
	return base
}

// FetchLlamaServerMetadata queries /props and /v1/models on a llama.cpp / llama serve endpoint.
func FetchLlamaServerMetadata(ctx context.Context, baseURL string, apiKey string, timeout time.Duration) (LlamaServerMetadata, error) {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	client := &http.Client{Timeout: timeout}

	nativeBase := LlamaNativeBaseURL(baseURL)
	openAIBase := LlamaOpenAIBaseURL(baseURL)

	var meta LlamaServerMetadata

	// 1. Query /props for server-wide default generation settings and chat template capabilities.
	propsReq, err := http.NewRequestWithContext(ctx, http.MethodGet, nativeBase+"/props", nil)
	if err == nil {
		if apiKey = strings.TrimSpace(apiKey); apiKey != "" {
			propsReq.Header.Set("Authorization", "Bearer "+apiKey)
		}
		propsResp, propsErr := client.Do(propsReq)
		if propsErr == nil && propsResp.StatusCode < 300 {
			defer propsResp.Body.Close()
			body, readErr := io.ReadAll(propsResp.Body)
			if readErr == nil {
				var props LlamaServerProps
				if jsonErr := json.Unmarshal(body, &props); jsonErr == nil {
					meta.ModelAlias = strings.TrimSpace(props.ModelAlias)
					meta.ContextWindow = props.DefaultGenerationSettings.NCtx
					meta.SupportsReasoning = props.ChatTemplateCaps.SupportsReasoningEffort ||
						len(props.ChatTemplateCaps.ReasoningEffortLevels) > 0 ||
						(props.DefaultGenerationSettings.Params.ReasoningFormat != "" && props.DefaultGenerationSettings.Params.ReasoningFormat != "none") ||
						props.ChatTemplateCaps.SupportsPreserveReason
					meta.ReasoningLevels = append([]string(nil), props.ChatTemplateCaps.ReasoningEffortLevels...)
				}
			}
		} else if propsResp != nil {
			propsResp.Body.Close()
		}
	}

	// 2. Query /v1/models for the list of available models and individual model metadata.
	modelsReq, err := http.NewRequestWithContext(ctx, http.MethodGet, openAIBase+"/models", nil)
	if err != nil {
		return meta, fmt.Errorf("create llama models request: %w", err)
	}
	if apiKey != "" {
		modelsReq.Header.Set("Authorization", "Bearer "+apiKey)
	}

	modelsResp, err := client.Do(modelsReq)
	if err != nil {
		return meta, fmt.Errorf("send llama models request: %w", err)
	}
	defer modelsResp.Body.Close()

	if modelsResp.StatusCode >= 300 {
		return meta, fmt.Errorf("llama models request failed with status: %s", modelsResp.Status)
	}

	modelsBody, err := io.ReadAll(modelsResp.Body)
	if err != nil {
		return meta, fmt.Errorf("read llama models response: %w", err)
	}

	var parsedModels struct {
		Data []struct {
			ID   string `json:"id"`
			Meta struct {
				NCtx int64 `json:"n_ctx"`
			} `json:"meta"`
		} `json:"data"`
	}

	if err := json.Unmarshal(modelsBody, &parsedModels); err == nil && len(parsedModels.Data) > 0 {
		for _, item := range parsedModels.Data {
			id := strings.TrimSpace(item.ID)
			if id == "" {
				continue
			}
			ctxWindow := item.Meta.NCtx
			if ctxWindow <= 0 {
				ctxWindow = meta.ContextWindow
			}
			meta.Models = append(meta.Models, LlamaModelInfo{
				ID:                id,
				DisplayName:       FormatLlamaModelDisplayName(id),
				ContextWindow:     ctxWindow,
				SupportsReasoning: meta.SupportsReasoning,
				ReasoningLevels:   meta.ReasoningLevels,
			})
		}
	}

	if len(meta.Models) == 0 && meta.ModelAlias != "" {
		meta.Models = append(meta.Models, LlamaModelInfo{
			ID:                meta.ModelAlias,
			DisplayName:       FormatLlamaModelDisplayName(meta.ModelAlias),
			ContextWindow:     meta.ContextWindow,
			SupportsReasoning: meta.SupportsReasoning,
			ReasoningLevels:   meta.ReasoningLevels,
		})
	}

	if len(meta.Models) > 0 {
		meta.ActiveModel = meta.Models[0].ID
		if meta.ContextWindow <= 0 {
			meta.ContextWindow = meta.Models[0].ContextWindow
		}
	}

	return meta, nil
}

// FormatLlamaModelDisplayName strips file paths and .gguf extensions for clean UI rendering.
func FormatLlamaModelDisplayName(rawModel string) string {
	model := strings.TrimSpace(rawModel)
	if model == "" {
		return ""
	}
	// Normalize Windows and Unix path separators
	normalized := strings.ReplaceAll(model, "\\", "/")
	base := filepath.Base(normalized)
	base = strings.TrimSuffix(base, ".gguf")
	base = strings.TrimSuffix(base, ".GGUF")
	if base == "." || base == "/" || base == "" {
		return model
	}
	return base
}

// FormatLlamaModelSummary formats e.g. "Qwen3.8-27B (81k ctx, reasoning: low/medium/xhigh)".
func FormatLlamaModelSummary(model string, meta LlamaServerMetadata) string {
	displayName := FormatLlamaModelDisplayName(model)
	if displayName == "" {
		displayName = model
	}
	if displayName == "" {
		displayName = "model"
	}

	var ctxWindow int64
	for _, m := range meta.Models {
		if strings.EqualFold(m.ID, model) {
			ctxWindow = m.ContextWindow
			break
		}
	}
	if ctxWindow <= 0 {
		ctxWindow = meta.ContextWindow
	}

	parts := []string{}
	if ctxWindow > 0 {
		parts = append(parts, formatLlamaTokens(ctxWindow)+" ctx")
	}

	if meta.SupportsReasoning {
		if len(meta.ReasoningLevels) > 0 {
			parts = append(parts, "reasoning: "+strings.Join(meta.ReasoningLevels, "/"))
		} else {
			parts = append(parts, "reasoning: supported")
		}
	}

	if len(parts) == 0 {
		return displayName
	}
	return fmt.Sprintf("%s (%s)", displayName, strings.Join(parts, ", "))
}

func formatLlamaTokens(tokens int64) string {
	if tokens >= 1000 && tokens%1000 == 0 {
		return fmt.Sprintf("%dk", tokens/1000)
	}
	if tokens >= 1000 {
		return fmt.Sprintf("%.1fk", float64(tokens)/1000)
	}
	return fmt.Sprintf("%d", tokens)
}
