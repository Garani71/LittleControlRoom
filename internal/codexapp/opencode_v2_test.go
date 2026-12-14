package codexapp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"lcroom/internal/codexcli"
)

func TestOpenCodeV2DetectsAPIVersionWithBasicAuth(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("opencode:server-secret"))
		if got := r.Header.Get("Authorization"); got != wantAuth {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Path != "/api/info" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"data":{"version":"2.2.3"}}`))
	}))
	t.Cleanup(server.Close)
	session := &openCodeSession{baseURL: server.URL, http: server.Client(), password: "server-secret"}
	if err := session.detectOpenCodeAPIVersion(context.Background(), false); err != nil {
		t.Fatalf("detectOpenCodeAPIVersion() error = %v", err)
	}
	if !session.apiV2 {
		t.Fatal("server was not detected as OpenCode v2")
	}
}

func TestOpenCodeV2ModelDiscoveryIncludesCustomProvider(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/provider":
			_, _ = w.Write([]byte(`{"data":[{"id":"strata","name":"Strata Gateway"}]}`))
		case "/api/model":
			_, _ = w.Write([]byte(`{"data":[{"id":"code-v2","providerID":"strata","name":"Code V2","status":"active","variants":[{"id":"high","name":"High","options":{"reasoningEffort":"high"}}]}]}`))
		case "/api/model/default":
			_, _ = w.Write([]byte(`{"data":{"providerID":"strata","modelID":"code-v2"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	session := &openCodeSession{baseURL: server.URL, http: server.Client(), apiV2: true, projectPath: "/repos/demo"}
	models, err := session.refreshModelOptions(context.Background())
	if err != nil {
		t.Fatalf("refreshModelOptions() error = %v", err)
	}
	if len(models) != 1 {
		t.Fatalf("models = %#v, want the Strata custom model", models)
	}
	if models[0].Model != "strata/code-v2" || models[0].DisplayName != "Strata Gateway / Code V2" || !models[0].IsDefault {
		t.Fatalf("Strata option = %#v", models[0])
	}
	if len(models[0].SupportedReasoningEfforts) != 1 || models[0].SupportedReasoningEfforts[0].ReasoningEffort != "high" {
		t.Fatalf("reasoning options = %#v", models[0].SupportedReasoningEfforts)
	}
}

func TestOpenCodeV2ReadSessionMessagesHandlesCursorAndNormalizesParts(t *testing.T) {
	var requests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.URL.Path != "/api/session/ses_1/message" || r.URL.Query().Get("limit") != "100" {
			t.Errorf("unexpected message request: %s?%s", r.URL.Path, r.URL.RawQuery)
		}
		if requests == 1 && (r.URL.Query().Get("order") != "asc" || r.URL.Query().Get("cursor") != "") {
			t.Errorf("first message page query = %s, want ascending order without a cursor", r.URL.RawQuery)
		}
		if requests > 1 && (r.URL.Query().Get("order") != "" || r.URL.Query().Get("cursor") != "page-2") {
			t.Errorf("continued message page query = %s, want cursor without order", r.URL.RawQuery)
		}
		if r.Header.Get("Authorization") == "" {
			t.Error("v2 message request was missing server authentication")
		}
		if requests == 1 {
			_, _ = w.Write([]byte(`{"data":[{"id":"msg_user","sessionID":"ses_1","type":"user","time":{"created":1000},"text":"Inspect the v2 transcript"}],"cursor":{"next":"page-2"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":[{"id":"msg_assistant","sessionID":"ses_1","type":"assistant","agent":"build","model":{"providerID":"strata","id":"code-v2"},"time":{"created":2000,"completed":3000},"content":[{"type":"reasoning","text":"internal plan"},{"type":"tool","name":"bash","state":{"status":"completed","title":"Run checks","input":{"command":"go test ./..."}}},{"type":"text","text":"The checks passed."}]}],"cursor":{"next":null}}`))
	}))
	t.Cleanup(server.Close)
	session := &openCodeSession{baseURL: server.URL, http: server.Client(), apiV2: true, password: "server-secret", sessionID: "ses_1"}
	messages, err := session.readSessionMessages(context.Background(), "ses_1")
	if err != nil {
		t.Fatalf("readSessionMessages() error = %v", err)
	}
	if len(messages) != 2 || messages[0].Info.Role != "user" || messages[1].Info.ModelID != "code-v2" || messages[1].Info.ProviderID != "strata" {
		t.Fatalf("normalized messages = %#v", messages)
	}
	kind, toolText := renderOpenCodePart("assistant", messages[1].Parts[1])
	if kind != TranscriptTool || !strings.Contains(toolText, "Tool bash completed: Run checks") {
		t.Fatalf("normalized tool part did not preserve its name and state: %s (%s)", kind, toolText)
	}
	if requests != 2 {
		t.Fatalf("message pages = %d, want 2", requests)
	}
}

func TestOpenCodeV2TextEventsUseAssistantMessageIDAndOrdinal(t *testing.T) {
	session := &openCodeSession{
		apiV2: true, sessionID: "ses_1", notify: func() {},
		entryIndex: make(map[string]int), messageRole: make(map[string]string),
		partKind: make(map[string]TranscriptKind), partType: make(map[string]string),
	}
	session.handleEventData(`{"type":"session.text.delta","data":{"sessionID":"ses_1","assistantMessageID":"msg_assistant","ordinal":0,"delta":"Hello "}}`)
	session.handleEventData(`{"type":"session.text.delta","data":{"sessionID":"ses_1","assistantMessageID":"msg_assistant","ordinal":0,"delta":"world."}}`)
	session.handleEventData(`{"type":"session.text.ended","data":{"sessionID":"ses_1","assistantMessageID":"msg_assistant","ordinal":0,"text":"Hello world."}}`)

	if len(session.entries) != 1 {
		t.Fatalf("live text entries = %#v, want one merged text item", session.entries)
	}
	entry := session.entries[0]
	if entry.ItemID != "msg_assistant:text:0" || entry.Kind != TranscriptAgent || entry.Text != "Hello world." {
		t.Fatalf("live text entry = %#v", entry)
	}

	messages := normalizeOpenCodeV2Messages([]openCodeV2Message{{
		ID: "msg_assistant", SessionID: "ses_1", Type: "assistant",
		Content: []json.RawMessage{json.RawMessage(`{"type":"reasoning","text":"thinking"}`), json.RawMessage(`{"type":"text","text":"Hello world."}`)},
	}})
	var part struct {
		ID string `json:"id"`
	}
	if len(messages) != 1 || len(messages[0].Parts) != 2 || json.Unmarshal(messages[0].Parts[1], &part) != nil {
		t.Fatalf("normalized v2 assistant message = %#v", messages)
	}
	if part.ID != entry.ItemID {
		t.Fatalf("refreshed text part ID = %q, want live ID %q", part.ID, entry.ItemID)
	}
}

func TestOpenCodeV2ToolEventsTrackLiveActivity(t *testing.T) {
	session := &openCodeSession{
		apiV2: true, sessionID: "ses_1", notify: func() {},
		entryIndex: make(map[string]int), messageRole: make(map[string]string),
		partKind: make(map[string]TranscriptKind), partType: make(map[string]string),
		v2ToolActivity: make(map[string]openCodeV2ToolActivity),
	}
	session.handleEventData(`{"type":"session.tool.input.started","data":{"sessionID":"ses_1","assistantMessageID":"msg_assistant","id":"call_shell","name":"shell"}}`)
	if got := openCodeV2EntryText(session, "call_shell"); got != "Tool shell streaming" {
		t.Fatalf("tool input started text = %q", got)
	}
	session.handleEventData(`{"type":"session.tool.input.delta","data":{"sessionID":"ses_1","assistantMessageID":"msg_assistant","id":"call_shell","delta":"{\\"command\\":\\"go test ./...\\"}"}}`)
	session.handleEventData(`{"type":"session.tool.input.ended","data":{"sessionID":"ses_1","assistantMessageID":"msg_assistant","id":"call_shell","text":"{\"command\":\"go test ./...\"}"}}`)
	if got := openCodeV2EntryText(session, "call_shell"); got != "Tool shell streaming: go test ./..." {
		t.Fatalf("tool input ended text = %q", got)
	}
	session.handleEventData(`{"type":"session.tool.called","data":{"sessionID":"ses_1","assistantMessageID":"msg_assistant","id":"call_shell","input":{"command":"go test ./..."},"executed":true}}`)
	if got := openCodeV2EntryText(session, "call_shell"); got != "Tool shell running: go test ./..." {
		t.Fatalf("tool called text = %q", got)
	}
	session.handleEventData(`{"type":"session.tool.progress","data":{"sessionID":"ses_1","assistantMessageID":"msg_assistant","id":"call_shell","metadata":{"title":"Checking the project"}}}`)
	if got := openCodeV2EntryText(session, "call_shell"); got != "Tool shell running: Checking the project" {
		t.Fatalf("tool progress text = %q", got)
	}
	session.handleEventData(`{"type":"session.tool.success","data":{"sessionID":"ses_1","assistantMessageID":"msg_assistant","id":"call_shell","content":[{"type":"text","text":"all checks passed"}],"metadata":{"title":"Run checks"},"executed":true}}`)
	if got := openCodeV2EntryText(session, "call_shell"); got != "Tool shell completed: Run checks" {
		t.Fatalf("tool success text = %q", got)
	}

	session.handleEventData(`{"type":"session.tool.input.started","data":{"sessionID":"ses_1","assistantMessageID":"msg_assistant","id":"call_read","name":"read"}}`)
	session.handleEventData(`{"type":"session.tool.called","data":{"sessionID":"ses_1","assistantMessageID":"msg_assistant","id":"call_read","input":{"filePath":"/workspace/missing.go"},"executed":true}}`)
	session.handleEventData(`{"type":"session.tool.failed","data":{"sessionID":"ses_1","assistantMessageID":"msg_assistant","id":"call_read","error":{"name":"ToolError","message":"file not found"},"executed":true}}`)
	if got := openCodeV2EntryText(session, "call_read"); got != "Tool read error: file not found" {
		t.Fatalf("tool failed text = %q", got)
	}
}

func openCodeV2EntryText(session *openCodeSession, itemID string) string {
	for _, entry := range session.entries {
		if entry.ItemID == itemID {
			return entry.Text
		}
	}
	return ""
}

func TestOpenCodeV2SubmitSelectsModelAndAgentBeforePrompt(t *testing.T) {
	imagePath := filepath.Join(t.TempDir(), "capture.png")
	if err := os.WriteFile(imagePath, []byte("png-data"), 0o600); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			t.Error("v2 command request was missing server authentication")
		}
		body := map[string]any{}
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&body)
		}
		switch r.URL.Path {
		case "/api/session/ses_1/model":
			model, _ := body["model"].(map[string]any)
			if model["providerID"] != "strata" || model["id"] != "code-v2" || model["variant"] != "high" {
				t.Errorf("model selection = %#v", body)
			}
			seen["model"] = true
		case "/api/session/ses_1/agent":
			if body["agent"] != "build" {
				t.Errorf("agent selection = %#v", body)
			}
			seen["agent"] = true
		case "/api/session/ses_1/prompt":
			if body["text"] != "Inspect this image" {
				t.Errorf("prompt body = %#v", body)
			}
			files, _ := body["files"].([]any)
			if len(files) != 1 {
				t.Errorf("prompt files = %#v", body["files"])
			} else if file, _ := files[0].(map[string]any); file["filename"] != "capture.png" || !strings.HasPrefix(fmt.Sprint(file["url"]), "data:image/png;base64,") {
				t.Errorf("prompt file = %#v", files[0])
			}
			seen["prompt"] = true
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	session := &openCodeSession{
		baseURL: server.URL, http: server.Client(), apiV2: true, password: "server-secret",
		sessionID: "ses_1", agent: "build", entryIndex: make(map[string]int), messageRole: make(map[string]string),
		partKind: make(map[string]TranscriptKind), partType: make(map[string]string),
	}
	if err := session.submitOpenCodeV2Prompt("ses_1", Submission{
		Text: "Inspect this image", Attachments: []Attachment{{Kind: AttachmentLocalImage, Path: imagePath}},
	}, "build", "strata/code-v2", "high"); err != nil {
		t.Fatalf("submitOpenCodeV2Prompt() error = %v", err)
	}
	for _, key := range []string{"model", "agent", "prompt"} {
		if !seen[key] {
			t.Errorf("did not issue v2 %s request", key)
		}
	}
}

func TestOpenCodeV2PermissionReplyUsesV2RouteAndDecision(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/session/ses_1/permission/perm_1/reply" {
			http.NotFound(w, r)
			return
		}
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode permission reply: %v", err)
		}
		if body["decision"] != "always" || body["reply"] != "" {
			t.Errorf("permission payload = %#v", body)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	session := &openCodeSession{
		baseURL: server.URL, http: server.Client(), apiV2: true, sessionID: "ses_1",
	}
	if err := session.postJSON(context.Background(), "/permission/perm_1/reply", openCodePermissionReply{Reply: "always"}, nil); err != nil {
		t.Fatalf("post v2 permission reply: %v", err)
	}
}

func TestOpenCodeV2FormEventAndReply(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/session/ses_1/form/form_1/reply":
			var body struct {
				Answer map[string]any `json:"answer"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode form reply: %v", err)
			}
			if body.Answer["choice"] != "continue" {
				t.Errorf("form answer = %#v", body.Answer)
			}
			w.WriteHeader(http.StatusNoContent)
		case "/api/session/ses_1/permission", "/api/session/ses_1/form":
			_, _ = w.Write([]byte(`{"data":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	session := &openCodeSession{
		baseURL: server.URL, http: server.Client(), apiV2: true, sessionID: "ses_1", notify: func() {},
		entryIndex: make(map[string]int), messageRole: make(map[string]string), partKind: make(map[string]TranscriptKind),
	}
	session.handleEventData(`{"type":"form.created","data":{"sessionID":"ses_1","form":{"id":"form_1","sessionID":"ses_1","questions":[{"id":"choice","header":"Next","question":"Should I continue?","options":[{"label":"continue"}]}]}}}`)
	if got := session.StateSnapshot().PendingToolInput; got == nil || got.ID != "form_1" || len(got.Questions) != 1 || got.Questions[0].ID != "choice" {
		t.Fatalf("pending v2 form = %#v", got)
	}
	if err := session.RespondToolInput(map[string][]string{"choice": {"continue"}}); err != nil {
		t.Fatalf("RespondToolInput() error = %v", err)
	}
	if got := session.StateSnapshot().PendingToolInput; got != nil {
		t.Fatalf("pending form after reply = %#v, want cleared", got)
	}
}

func TestOpenCodeLiveServerSessionContracts(t *testing.T) {
	if os.Getenv("LCROOM_OPENCODE_LIVE_TEST") != "1" {
		t.Skip("set LCROOM_OPENCODE_LIVE_TEST=1 to exercise the installed OpenCode server")
	}
	profile := t.TempDir()
	projectPath, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	configHome := filepath.Join(profile, "config")
	useOperatorConfig := os.Getenv("LCROOM_OPENCODE_LIVE_CONFIG") == "1"
	if useOperatorConfig {
		home, err := os.UserHomeDir()
		if err != nil {
			t.Fatal(err)
		}
		configHome = filepath.Join(home, ".config")
	}
	cmd, err := buildOpenCodeServerCommandForLaunch(LaunchRequest{
		Provider: ProviderOpenCode, ProjectPath: projectPath, Preset: "full-auto",
	}, "")
	if err != nil {
		t.Fatalf("build OpenCode launch command: %v", err)
	}
	cmd.Env = envWithOverride(cmd.Env, "XDG_CONFIG_HOME", configHome)
	cmd.Env = withEnvOverride(cmd.Env, "XDG_DATA_HOME", filepath.Join(profile, "data"))
	cmd.Env = withEnvOverride(cmd.Env, "OPENCODE_DISABLE_EXTERNAL_SKILLS", "1")
	baseURL, password, v2Hint, exited, err := startOpenCodeServerCommandWithAuth(cmd, openCodeRPCTimeout)
	if err != nil {
		t.Fatalf("start installed OpenCode server: %v", err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			<-exited
		}
	})
	session := &openCodeSession{
		baseURL: baseURL, password: password, apiV2: v2Hint, http: newOpenCodeHTTPClient(),
		projectPath: projectPath, notify: func() {}, entryIndex: make(map[string]int), messageRole: make(map[string]string),
		partKind: make(map[string]TranscriptKind), partType: make(map[string]string),
	}
	if err := session.detectOpenCodeAPIVersion(context.Background(), v2Hint); err != nil {
		t.Fatal(err)
	}
	var agents openCodeAgents
	if err := session.getJSON(context.Background(), "/agent", &agents); err != nil {
		t.Fatalf("GET agent list (v2=%t): %v", session.apiV2, err)
	}
	var created openCodeSessionEnvelope
	if err := session.postJSON(context.Background(), "/session", nil, &created); err != nil {
		t.Fatalf("POST session (v2=%t): %v", session.apiV2, err)
	}
	if strings.TrimSpace(created.ID) == "" {
		t.Fatal("created session has no ID")
	}
	session.sessionID = created.ID
	if _, err := session.readSessionMessages(context.Background(), created.ID); err != nil {
		t.Fatalf("GET session messages (v2=%t): %v", session.apiV2, err)
	}
	var statuses openCodeSessionStatusMap
	if err := session.getJSON(context.Background(), "/session/status", &statuses); err != nil {
		t.Fatalf("GET session status (v2=%t): %v", session.apiV2, err)
	}
	if err := session.refreshPendingRequests(context.Background()); err != nil {
		t.Fatalf("GET pending requests (v2=%t): %v", session.apiV2, err)
	}
	if useOperatorConfig {
		models, err := session.refreshModelOptions(context.Background())
		if err != nil {
			t.Fatalf("model discovery failed against the operator OpenCode config: %s", safeOpenCodeTestError(err))
		}
		found := false
		for _, model := range models {
			if model.Model == "strata/qwen4-35b-a3b-ud-iq4_xs" {
				found = true
				break
			}
		}
		if !found {
			t.Fatal("the configured Strata model was not returned by the v2 model API")
		}
	}
}

func TestOpenCodeV2StrataInferenceSmoke(t *testing.T) {
	if os.Getenv("LCROOM_OPENCODE_STRATA_SMOKE") != "1" {
		t.Skip("set LCROOM_OPENCODE_STRATA_SMOKE=1 to send one short prompt through the configured Strata model")
	}
	if _, err := exec.LookPath("opencode"); err != nil {
		t.Skip("opencode binary not available")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	projectPath := t.TempDir()
	dataDir := t.TempDir()
	sessionAny, err := newOpenCodeSession(LaunchRequest{
		Provider:         ProviderOpenCode,
		ProjectPath:      projectPath,
		ForceNew:         true,
		Preset:           codexcli.PresetSafe,
		PendingModel:     "strata/qwen4-35b-a3b-ud-iq4_xs",
		OpenCodeDataHome: dataDir,
	}, func() {})
	if err != nil {
		t.Fatalf("new OpenCode session: %s", safeOpenCodeTestError(err))
	}
	defer func() {
		_ = sessionAny.Close()
		if waiter, ok := sessionAny.(closeWaiter); ok {
			waiter.WaitClosed(10 * time.Second)
		}
	}()
	session, ok := sessionAny.(*openCodeSession)
	if !ok {
		t.Fatalf("session type = %T, want *openCodeSession", sessionAny)
	}
	if !session.apiV2 {
		t.Fatal("installed OpenCode CLI did not expose the v2 API")
	}
	const expected = "LCR_STRATA_SMOKE_OK"
	if err := session.Submit("Reply with exactly this text and no other words: " + expected); err != nil {
		t.Fatalf("submit Strata smoke prompt: %v", err)
	}
	deadline := time.Now().Add(3 * time.Minute)
	nextRefresh := time.Time{}
	for time.Now().Before(deadline) {
		if time.Now().After(nextRefresh) {
			_ = session.refreshSessionState(context.Background(), false)
			nextRefresh = time.Now().Add(3 * time.Second)
		}
		snapshot := session.Snapshot()
		if strings.Contains(snapshot.Transcript, expected) {
			return
		}
		if !snapshot.Busy && strings.TrimSpace(snapshot.LastError) != "" {
			t.Fatalf("Strata smoke turn failed: status=%q error=%s", snapshot.Status, safeOpenCodeTestError(fmt.Errorf("%s", snapshot.LastError)))
		}
		time.Sleep(500 * time.Millisecond)
	}
	snapshot := session.Snapshot()
	t.Fatalf("timed out waiting for Strata reply: busy=%v status=%q error=%s transcript=%q", snapshot.Busy, snapshot.Status, safeOpenCodeTestError(fmt.Errorf("%s", snapshot.LastError)), snapshot.Transcript)
}

func safeOpenCodeTestError(err error) string {
	if err == nil {
		return ""
	}
	parts := strings.SplitN(err.Error(), ":", 3)
	if len(parts) >= 2 {
		return strings.TrimSpace(parts[0] + ":" + parts[1])
	}
	return fmt.Sprintf("%T", err)
}
