package codexapp

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"lcroom/internal/browserctl"
	"lcroom/internal/codexcli"
	"lcroom/internal/projectrun"
)

const (
	openCodeRPCTimeout          = 20 * time.Second
	openCodeReconnectDelay      = 500 * time.Millisecond
	openCodeMaxReconnectDelay   = 10 * time.Second
	openCodeStreamRecoverMsg    = "OpenCode event stream reconnected"
	openCodeStreamDisconnectMsg = "OpenCode event stream disconnected; reconnecting..."
	openCodeListeningPrefix     = "opencode server listening on "
	openCodeDefaultAgent        = "build"
	openCodeIdleShutdownAfter   = idleShutdownAfter
)

type openCodeSession struct {
	controlInput             ControlInputState
	turnAdmission            func() (func(), error)
	projectPath              string
	preset                   codexcli.Preset
	notify                   func()
	playwrightPolicy         browserctl.Policy
	controlSessionKey        string
	managedBrowserSessionKey string
	dataDir                  string
	browserActivity          browserctl.SessionActivity
	browserHandoffPending    bool
	browserHandoffAt         time.Time
	browserHandoffPartID     string
	browserHandoffResolved   map[string]struct{}
	browserAttentionMessage  string
	currentBrowserPageURL    string
	openCodeConfigOverlay    string
	runtimeManager           *projectrun.Manager

	cmd      *exec.Cmd
	http     *http.Client
	baseURL  string
	apiV2    bool
	password string
	agent    string
	cancel   context.CancelFunc
	exitCh   chan struct{}
	exitOnce sync.Once

	mu                 sync.Mutex
	sessionID          string
	started            bool
	busy               bool
	busyExternal       bool
	closed             bool
	status             string
	lastError          string
	lastSystemNotice   string
	lastActivityAt     time.Time
	busySince          time.Time
	lastBusyActivityAt time.Time
	currentCWD         string
	model              string
	modelProvider      string
	reasoningEffort    string
	pendingModel       string
	pendingReasoning   string
	pendingFromLaunch  bool
	activeTurnID       string
	tokenUsage         *threadTokenUsage
	entries            []transcriptEntry
	entryIndex         map[string]int
	messageRole        map[string]string
	partKind           map[string]TranscriptKind
	partType           map[string]string
	v2ToolActivity     map[string]openCodeV2ToolActivity
	modelOptions       []ModelOption
	modelOptionsByKey  map[string]ModelOption
	pendingApproval    *ApprovalRequest
	pendingToolInput   *ToolInputRequest
	mcpUsage           map[string]*mcpUsageStats
	mcpUsageItemIDs    map[string]struct{}
	transcriptRevision uint64
	transcriptCache    transcriptExportCache
}

type openCodeSessionEnvelope struct {
	ID        string `json:"id"`
	Directory string `json:"directory"`
	Location  struct {
		Directory string `json:"directory"`
	} `json:"location"`
	Time openCodeSessionTime `json:"time"`
}

type openCodeSessionTime struct {
	Created int64 `json:"created"`
	Updated int64 `json:"updated"`
}

type openCodeSessionStatusMap map[string]openCodeStatus

type openCodeStatus struct {
	Type    string `json:"type"`
	Attempt int    `json:"attempt,omitempty"`
	Message string `json:"message,omitempty"`
	Next    int64  `json:"next,omitempty"`
}

type openCodeMessage struct {
	Info  openCodeMessageInfo `json:"info"`
	Parts []json.RawMessage   `json:"parts"`
}

type openCodeV2Message struct {
	ID        string `json:"id"`
	SessionID string `json:"sessionID"`
	Type      string `json:"type"`
	Agent     string `json:"agent"`
	Model     struct {
		ID         string `json:"id"`
		ModelID    string `json:"modelID"`
		ProviderID string `json:"providerID"`
	} `json:"model"`
	Time struct {
		Created   int64 `json:"created"`
		Completed int64 `json:"completed"`
	} `json:"time"`
	Tokens *struct {
		Total     int64 `json:"total"`
		Input     int64 `json:"input"`
		Output    int64 `json:"output"`
		Reasoning int64 `json:"reasoning"`
		Cache     struct {
			Read  int64 `json:"read"`
			Write int64 `json:"write"`
		} `json:"cache"`
	} `json:"tokens"`
	Path struct {
		CWD  string `json:"cwd"`
		Root string `json:"root"`
	} `json:"path"`
	Content []json.RawMessage     `json:"content"`
	Text    string                `json:"text"`
	Files   []json.RawMessage     `json:"files"`
	Error   *openCodeMessageError `json:"error,omitempty"`
}

type openCodeMessageInfo struct {
	ID         string                `json:"id"`
	SessionID  string                `json:"sessionID"`
	Role       string                `json:"role"`
	ModelID    string                `json:"modelID"`
	ProviderID string                `json:"providerID"`
	Agent      string                `json:"agent"`
	Finish     string                `json:"finish"`
	Error      *openCodeMessageError `json:"error,omitempty"`
	Path       struct {
		CWD  string `json:"cwd"`
		Root string `json:"root"`
	} `json:"path"`
	Time struct {
		Created   int64 `json:"created"`
		Completed int64 `json:"completed"`
	} `json:"time"`
	Tokens *struct {
		Total     int64 `json:"total"`
		Input     int64 `json:"input"`
		Output    int64 `json:"output"`
		Reasoning int64 `json:"reasoning"`
		Cache     struct {
			Read  int64 `json:"read"`
			Write int64 `json:"write"`
		} `json:"cache"`
	} `json:"tokens"`
}

type openCodeMessageError struct {
	Name string `json:"name"`
	Data struct {
		Message    string `json:"message"`
		StatusCode int    `json:"statusCode"`
		Metadata   struct {
			URL string `json:"url"`
		} `json:"metadata"`
	} `json:"data"`
}

type openCodePartHeader struct {
	ID        string `json:"id"`
	SessionID string `json:"sessionID"`
	MessageID string `json:"messageID"`
	Type      string `json:"type"`
}

type openCodeEvent struct {
	Type       string          `json:"type"`
	Properties json.RawMessage `json:"properties"`
	Data       json.RawMessage `json:"data"`
	Location   struct {
		Directory string `json:"directory"`
	} `json:"location"`
}

type openCodeEventMessageUpdated struct {
	Info openCodeMessageInfo `json:"info"`
}

type openCodeEventPartUpdated struct {
	Part json.RawMessage `json:"part"`
}

type openCodeEventPartDelta struct {
	SessionID string `json:"sessionID"`
	MessageID string `json:"messageID"`
	PartID    string `json:"partID"`
	Field     string `json:"field"`
	Delta     string `json:"delta"`
}

type openCodeV2EventPayload struct {
	SessionID          string          `json:"sessionID"`
	AssistantMessageID string          `json:"assistantMessageID"`
	MessageID          string          `json:"messageID"`
	PartID             string          `json:"partID"`
	Ordinal            int             `json:"ordinal"`
	ID                 string          `json:"id"`
	CallID             string          `json:"callID"`
	Name               string          `json:"name"`
	Field              string          `json:"field"`
	Delta              string          `json:"delta"`
	Text               string          `json:"text"`
	Input              json.RawMessage `json:"input"`
	Executed           bool            `json:"executed"`
	Content            json.RawMessage `json:"content"`
	Metadata           json.RawMessage `json:"metadata"`
	Error              json.RawMessage `json:"error"`
	Reason             string          `json:"reason"`
	Status             json.RawMessage `json:"status"`
	Part               json.RawMessage `json:"part"`
	Form               openCodeV2Form  `json:"form"`
}

type openCodeEventSessionStatus struct {
	SessionID string         `json:"sessionID"`
	Status    openCodeStatus `json:"status"`
}

type openCodeProvidersResponse struct {
	Providers []openCodeProviderEnvelope `json:"providers"`
	Default   map[string]string          `json:"default"`
}

type openCodeProviderEnvelope struct {
	ID     string                           `json:"id"`
	Name   string                           `json:"name"`
	Models map[string]openCodeProviderModel `json:"models"`
}

type openCodeV2Provider struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type openCodeProviderModel struct {
	ID          string `json:"id"`
	ProviderID  string `json:"providerID"`
	Name        string `json:"name"`
	Status      string `json:"status"`
	Description string `json:"description"`
	Limit       struct {
		Context int64 `json:"context"`
	} `json:"limit"`
	Capabilities struct {
		Reasoning  bool `json:"reasoning"`
		Attachment bool `json:"attachment"`
	} `json:"capabilities"`
	Options  map[string]any  `json:"options"`
	Variants json.RawMessage `json:"variants"`
}

type openCodeAgents []struct {
	Name string `json:"name"`
	Mode string `json:"mode"`
}

type openCodePromptRequest struct {
	Model   *openCodePromptModel `json:"model,omitempty"`
	Agent   string               `json:"agent,omitempty"`
	Variant string               `json:"variant,omitempty"`
	Parts   []openCodePromptPart `json:"parts"`
}

type openCodePromptModel struct {
	ProviderID string `json:"providerID"`
	ModelID    string `json:"modelID"`
}

type openCodePromptPart struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	Mime     string `json:"mime,omitempty"`
	Filename string `json:"filename,omitempty"`
	URL      string `json:"url,omitempty"`
}

type openCodePermissionRequest struct {
	ID         string         `json:"id"`
	SessionID  string         `json:"sessionID"`
	Permission string         `json:"permission"`
	Patterns   []string       `json:"patterns"`
	Metadata   map[string]any `json:"metadata"`
}

type openCodePermissionReply struct {
	Reply   string `json:"reply"`
	Message string `json:"message,omitempty"`
}

type openCodeQuestionRequest struct {
	ID        string `json:"id"`
	SessionID string `json:"sessionID"`
	Questions []struct {
		Question string `json:"question"`
		Header   string `json:"header"`
		Options  []struct {
			Label       string `json:"label"`
			Description string `json:"description"`
		} `json:"options"`
		Multiple bool `json:"multiple"`
		Custom   bool `json:"custom"`
	} `json:"questions"`
}

type openCodeQuestionReply struct {
	Answers [][]string `json:"answers"`
}

type openCodeV2Form struct {
	ID        string `json:"id"`
	SessionID string `json:"sessionID"`
	Status    string `json:"status"`
	Questions []struct {
		ID       string `json:"id"`
		Header   string `json:"header"`
		Title    string `json:"title"`
		Question string `json:"question"`
		Prompt   string `json:"prompt"`
		Custom   bool   `json:"custom"`
		Multiple bool   `json:"multiple"`
		Options  []struct {
			Label       string `json:"label"`
			Description string `json:"description"`
		} `json:"options"`
	} `json:"questions"`
}

type openCodeV2ToolActivity struct {
	MessageID string
	Name      string
	Status    string
	Input     json.RawMessage
	Title     string
}

func newOpenCodeHTTPClient() *http.Client {
	// Use per-request contexts for RPC deadlines and leave the shared client
	// without a global timeout so the long-lived SSE event stream can stay open.
	return &http.Client{}
}

func newOpenCodeSession(req LaunchRequest, notify func()) (Session, error) {
	ctx, cancel := context.WithCancel(context.Background())
	ensureManagedPlaywrightSessionKey(&req)
	ensureTodoCaptureSessionKey(&req)
	policy := req.PlaywrightPolicy.Normalize()
	s := &openCodeSession{
		turnAdmission:            turnAdmissionForLaunch(req),
		projectPath:              req.ProjectPath,
		preset:                   req.Preset,
		notify:                   notify,
		playwrightPolicy:         policy,
		controlSessionKey:        strings.TrimSpace(req.TodoCaptureSessionKey),
		managedBrowserSessionKey: strings.TrimSpace(req.ManagedBrowserSessionKey),
		dataDir:                  browserctl.EffectiveDataDir(req.AppDataDir),
		browserActivity:          browserctl.DefaultSessionActivity(policy),
		runtimeManager:           req.RuntimeManager,
		http:                     newOpenCodeHTTPClient(),
		agent:                    openCodeDefaultAgent,
		cancel:                   cancel,
		exitCh:                   make(chan struct{}),
		entryIndex:               make(map[string]int),
		messageRole:              make(map[string]string),
		partKind:                 make(map[string]TranscriptKind),
		partType:                 make(map[string]string),
		v2ToolActivity:           make(map[string]openCodeV2ToolActivity),
		modelOptionsByKey:        make(map[string]ModelOption),
		status:                   "Starting OpenCode server...",
		lastActivityAt:           time.Now(),
	}
	if err := s.start(ctx, req); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func (s *openCodeSession) ProjectPath() string {
	return s.projectPath
}

func (s *openCodeSession) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, transcript := s.exportedTranscriptLocked()
	snapshot := s.stateSnapshotLocked()
	snapshot.Entries = entries
	snapshot.Transcript = transcript
	return snapshot
}

func (s *openCodeSession) TrySnapshot() (Snapshot, bool) {
	if !s.mu.TryLock() {
		return Snapshot{}, false
	}
	defer s.mu.Unlock()
	entries, transcript := s.exportedTranscriptLocked()
	snapshot := s.stateSnapshotLocked()
	snapshot.Entries = entries
	snapshot.Transcript = transcript
	return snapshot, true
}

func (s *openCodeSession) StateSnapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stateSnapshotLocked()
}

func (s *openCodeSession) TryStateSnapshot() (Snapshot, bool) {
	if !s.mu.TryLock() {
		return Snapshot{}, false
	}
	defer s.mu.Unlock()
	return s.stateSnapshotLocked(), true
}

func (s *openCodeSession) stateSnapshotLocked() Snapshot {
	return Snapshot{
		Provider:                 ProviderOpenCode,
		ProjectPath:              s.projectPath,
		ThreadID:                 s.sessionID,
		Preset:                   s.preset,
		BrowserActivity:          s.browserActivity.Normalize(),
		ControlInput:             s.controlInput,
		ControlSessionKey:        strings.TrimSpace(s.controlSessionKey),
		ManagedBrowserSessionKey: strings.TrimSpace(s.managedBrowserSessionKey),
		CurrentBrowserPageURL:    strings.TrimSpace(s.currentBrowserPageURL),
		TranscriptRevision:       s.transcriptRevision,
		Phase:                    s.phaseLocked(),
		Started:                  s.started,
		Busy:                     s.busy,
		BusyExternal:             s.busyExternal,
		BusySince:                s.busySinceLocked(),
		LastBusyActivityAt:       s.lastBusyActivityAt,
		Closed:                   s.closed,
		ActiveTurnID:             s.activeTurnID,
		PendingApproval:          cloneApprovalRequest(s.pendingApproval),
		PendingToolInput:         cloneToolInputRequest(s.pendingToolInput),
		ActivityPreview:          activityPreviewFromInternalEntries(s.entries),
		Status:                   s.status,
		LastError:                s.lastError,
		LastSystemNotice:         s.lastSystemNotice,
		LastActivityAt:           s.lastActivityAt,
		CurrentCWD:               s.currentCWD,
		Model:                    s.model,
		ModelProvider:            s.modelProvider,
		ReasoningEffort:          s.reasoningEffort,
		PendingModel:             s.pendingModel,
		PendingReasoning:         s.pendingReasoning,
		MCPUsage:                 exportedMCPUsageSnapshot(s.mcpUsage),
		TokenUsage:               exportedTokenUsageSnapshot(s.tokenUsage),
	}
}

func (s *openCodeSession) invalidateTranscriptCacheLocked() {
	s.transcriptCache.invalidate(&s.transcriptRevision)
}

func (s *openCodeSession) exportedTranscriptLocked() ([]TranscriptEntry, string) {
	if !s.transcriptCache.ready || s.transcriptCache.revision != s.transcriptRevision {
		entries := exportTranscriptEntries(s.entries)
		s.transcriptCache.entries = entries
		s.transcriptCache.transcript = buildTranscriptText(ProviderOpenCode, entries, "\n\n", false)
		s.transcriptCache.revision = s.transcriptRevision
		s.transcriptCache.ready = true
	}
	return cloneTranscriptEntries(s.transcriptCache.entries), s.transcriptCache.transcript
}

func (s *openCodeSession) phaseLocked() SessionPhase {
	switch {
	case s.closed:
		return SessionPhaseClosed
	case s.busyExternal:
		return SessionPhaseExternal
	case s.busy:
		return SessionPhaseRunning
	default:
		return SessionPhaseIdle
	}
}

func (s *openCodeSession) busySinceLocked() time.Time {
	if !s.busy {
		return time.Time{}
	}
	return s.busySince
}

func (s *openCodeSession) setBusyLocked(external bool) {
	now := time.Now()
	if !s.busy || s.busySince.IsZero() {
		s.busySince = now
	}
	s.busy = true
	s.busyExternal = external
	s.lastActivityAt = now
	s.lastBusyActivityAt = now
}

func (s *openCodeSession) touchBusyLocked() {
	now := time.Now()
	s.lastActivityAt = now
	if s.busy {
		s.lastBusyActivityAt = now
	}
}

func (s *openCodeSession) clearBusyLocked() {
	s.busy = false
	s.busyExternal = false
	s.busySince = time.Time{}
	s.lastBusyActivityAt = time.Time{}
	s.activeTurnID = ""
}

func (s *openCodeSession) Submit(prompt string) error {
	return s.SubmitInput(Submission{Text: prompt})
}

func (s *openCodeSession) SubmitInput(input Submission) error {

	input = normalizeSubmission(input)
	if input.Empty() {
		return nil
	}
	unlockAdmission, admissionErr := beginManagedSubmission(s.turnAdmission, input)
	if admissionErr != nil {
		return admissionErr
	}
	defer unlockAdmission()

	s.mu.Lock()
	if err := s.controlInput.accept(input); err != nil {
		s.mu.Unlock()
		return err
	}
	if input.RequireIdle && (s.busy || s.closed || s.pendingApproval != nil || s.pendingToolInput != nil || s.busyExternal) {
		s.mu.Unlock()
		return fmt.Errorf("caller is not idle; review delivery cannot steer it")
	}
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("opencode session is closed")
	}
	if s.busyExternal {
		s.mu.Unlock()
		return fmt.Errorf("this OpenCode session is already busy in another process; Little Control Room is read-only until it finishes")
	}
	sessionID := s.sessionID
	model := firstNonEmpty(strings.TrimSpace(s.pendingModel), strings.TrimSpace(s.model))
	reasoning := firstNonEmpty(strings.TrimSpace(s.pendingReasoning), strings.TrimSpace(s.reasoningEffort))
	agent := strings.TrimSpace(s.agent)
	s.touchLocked()
	s.status = "Sending prompt to OpenCode..."
	s.mu.Unlock()
	s.notify()

	var err error
	if s.apiV2 {
		err = s.submitOpenCodeV2Prompt(sessionID, input, agent, model, reasoning)
	} else {
		var payload openCodePromptRequest
		payload, err = buildOpenCodePromptRequest(input, agent, model, reasoning)
		if err == nil {
			err = s.postJSON(context.Background(), "/session/"+sessionID+"/prompt_async", payload, nil)
		}
	}
	if err != nil {
		s.appendSystemError(err)
		return err
	}

	s.mu.Lock()
	s.resolveBrowserHandoffLocked()
	s.setBusyLocked(false)
	if model != "" {
		s.model = model
	}
	if reasoning != "" {
		s.reasoningEffort = reasoning
	}
	s.pendingModel = ""
	s.pendingReasoning = ""
	s.status = "OpenCode is working..."
	if s.activeTurnID == "" {
		s.activeTurnID = sessionID
	}
	s.mu.Unlock()
	requestManagedBrowserHideAfterSubmission(s.dataDir, s.managedBrowserSessionKey, s.playwrightPolicy)
	s.notify()
	return nil
}

func (s *openCodeSession) submitOpenCodeV2Prompt(sessionID string, input Submission, agent, model, reasoning string) error {
	if providerID, modelID := splitOpenCodeModelKey(model); providerID != "" && modelID != "" {
		if err := s.postJSON(context.Background(), "/session/"+sessionID+"/model", openCodeV2ModelRequest{
			Model: openCodeV2ModelSelection{
				ID:         modelID,
				ProviderID: providerID,
				Variant:    strings.TrimSpace(reasoning),
			},
		}, nil); err != nil {
			return err
		}
	}
	if strings.TrimSpace(agent) != "" {
		if err := s.postJSON(context.Background(), "/session/"+sessionID+"/agent", openCodeV2AgentRequest{Agent: strings.TrimSpace(agent)}, nil); err != nil {
			return err
		}
	}
	payload, err := buildOpenCodeV2PromptRequest(input)
	if err != nil {
		return err
	}
	return s.postJSON(context.Background(), "/session/"+sessionID+"/prompt", payload, nil)
}

func (s *openCodeSession) ShowStatus() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("opencode session is closed")
	}
	statusText := buildOpenCodeStatusText(
		s.sessionID,
		s.projectPath,
		s.currentCWD,
		s.model,
		s.modelProvider,
		s.reasoningEffort,
		s.agent,
		s.tokenUsage,
	)
	s.touchLocked()
	s.appendEntryLocked("", TranscriptStatus, statusText)
	s.lastSystemNotice = "Displayed embedded OpenCode status"
	s.status = "Displayed embedded OpenCode status"
	s.mu.Unlock()
	s.notify()
	return nil
}

func (s *openCodeSession) ShowGoal() error {
	return fmt.Errorf("embedded OpenCode goals are not supported yet")
}

func (s *openCodeSession) SetGoal(objective string, tokenBudget *int64) error {
	return fmt.Errorf("embedded OpenCode goals are not supported yet")
}

func (s *openCodeSession) PauseGoal() error {
	return fmt.Errorf("embedded OpenCode goals are not supported yet")
}

func (s *openCodeSession) ResumeGoal() error {
	return fmt.Errorf("embedded OpenCode goals are not supported yet")
}

func (s *openCodeSession) ClearGoal() error {
	return fmt.Errorf("embedded OpenCode goals are not supported yet")
}

func (s *openCodeSession) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("opencode session is closed")
	}
	s.appendEntryLocked("", TranscriptSystem, "OpenCode manages conversation compaction automatically; manual /compact is not supported for this provider.")
	s.status = "Compaction is automatic for OpenCode"
	s.lastSystemNotice = "Compaction is automatic for OpenCode"
	s.notify()
	return nil
}

func (s *openCodeSession) Review() error {
	return fmt.Errorf("Embedded OpenCode review mode is not supported yet")
}

func (s *openCodeSession) ListModels() ([]ModelOption, error) {
	models, err := s.refreshModelOptions(context.Background())
	if err != nil {
		return nil, err
	}
	return models, nil
}

func (s *openCodeSession) StageModelOverride(model, reasoningEffort string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("opencode session is closed")
	}
	currentModel := strings.TrimSpace(s.model)
	currentReasoning := strings.TrimSpace(s.reasoningEffort)
	model = strings.TrimSpace(model)
	reasoningEffort = strings.TrimSpace(reasoningEffort)
	if model == "" {
		model = currentModel
	}
	if reasoningEffort == "" {
		reasoningEffort = currentReasoning
	}
	if strings.EqualFold(model, currentModel) && strings.EqualFold(reasoningEffort, currentReasoning) {
		s.pendingModel = ""
		s.pendingReasoning = ""
	} else {
		s.pendingModel, s.pendingReasoning = stagedModelOverride(currentModel, currentReasoning, model, reasoningEffort)
	}
	s.touchLocked()
	go s.notify()
	return nil
}

func (s *openCodeSession) Interrupt() error {
	s.mu.Lock()
	s.controlInput.stop()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("opencode session is closed")
	}
	if s.busyExternal {
		s.mu.Unlock()
		return fmt.Errorf("this OpenCode session is already busy in another process; interrupt it there or hide it here")
	}
	if !s.busy {
		s.mu.Unlock()
		return fmt.Errorf("no active OpenCode turn to interrupt")
	}
	sessionID := s.sessionID
	s.touchLocked()
	s.status = "Interrupting OpenCode turn..."
	s.mu.Unlock()
	s.notify()
	if err := s.postJSON(context.Background(), "/session/"+sessionID+"/abort", nil, nil); err != nil {
		s.appendSystemError(err)
		return err
	}
	return nil
}

func (s *openCodeSession) RespondApproval(decision ApprovalDecision) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("opencode session is closed")
	}
	request := cloneApprovalRequest(s.pendingApproval)
	if request == nil {
		s.mu.Unlock()
		return fmt.Errorf("no pending approval")
	}
	s.touchLocked()
	s.status = "Sending OpenCode approval decision..."
	s.mu.Unlock()
	s.notify()

	reply := "once"
	switch decision {
	case DecisionAcceptForSession:
		reply = "always"
	case DecisionDecline, DecisionCancel:
		reply = "reject"
	}
	if err := s.postJSON(context.Background(), "/permission/"+request.ID+"/reply", openCodePermissionReply{Reply: reply}, nil); err != nil {
		s.appendSystemError(err)
		return err
	}
	_ = s.refreshPendingRequests(context.Background())
	return nil
}

func (s *openCodeSession) RespondToolInput(answers map[string][]string) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("opencode session is closed")
	}
	request := cloneToolInputRequest(s.pendingToolInput)
	if request == nil {
		s.mu.Unlock()
		return fmt.Errorf("no pending question request")
	}
	s.touchLocked()
	s.status = "Sending OpenCode answers..."
	s.mu.Unlock()
	s.notify()

	ordered := make([][]string, 0, len(request.Questions))
	for _, question := range request.Questions {
		ordered = append(ordered, normalizeAnswerValues(answers[question.ID]))
	}
	var err error
	if s.apiV2 {
		mapped := make(map[string]any, len(request.Questions))
		for _, question := range request.Questions {
			values := normalizeAnswerValues(answers[question.ID])
			if question.MultiSelect {
				mapped[question.ID] = values
			} else if len(values) > 0 {
				mapped[question.ID] = values[0]
			} else {
				mapped[question.ID] = ""
			}
		}
		err = s.postJSON(context.Background(), "/session/"+s.sessionID+"/form/"+request.ID+"/reply", openCodeV2FormReply{Answer: mapped}, nil)
	} else {
		err = s.postJSON(context.Background(), "/question/"+request.ID+"/reply", openCodeQuestionReply{Answers: ordered}, nil)
	}
	if err != nil {
		s.appendSystemError(err)
		return err
	}
	_ = s.refreshPendingRequests(context.Background())
	return nil
}

type openCodeV2FormReply struct {
	Answer map[string]any `json:"answer"`
}

func (s *openCodeSession) RespondElicitation(decision ElicitationDecision, content json.RawMessage) error {
	return fmt.Errorf("OpenCode does not currently expose embedded MCP elicitation replies")
}

func (s *openCodeSession) Close() error {
	s.mu.Lock()
	s.controlInput.stop()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.clearBusyLocked()
	s.pendingApproval = nil
	s.pendingToolInput = nil
	s.resolveBrowserHandoffLocked()
	s.status = "OpenCode session closed"
	cmd := s.cmd
	cancel := s.cancel
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	} else {
		s.closeExitCh()
	}
	s.notify()
	return nil
}

func (s *openCodeSession) CloseDueToInactivity() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	if s.busy || s.pendingApproval != nil || s.pendingToolInput != nil || s.browserHandoffPending {
		s.touchLocked()
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.resolveBrowserHandoffLocked()
	s.status = idleShutdownNotice
	s.lastSystemNotice = idleShutdownNotice
	s.appendEntryLocked("", TranscriptSystem, idleShutdownNotice)
	cmd := s.cmd
	cancel := s.cancel
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	} else {
		s.closeExitCh()
	}
	s.notify()
	return nil
}

func (s *openCodeSession) WaitClosed(timeout time.Duration) bool {
	if s == nil {
		return true
	}
	s.mu.Lock()
	closed := s.closed
	exitCh := s.exitCh
	s.mu.Unlock()
	if !closed {
		return false
	}
	if timeout <= 0 {
		<-exitCh
		return true
	}
	select {
	case <-exitCh:
		return true
	case <-time.After(timeout):
		return false
	}
}

func (s *openCodeSession) RefreshBusyElsewhere() error {
	return s.refreshSessionState(context.Background(), true)
}

func (s *openCodeSession) ReconcileBusyState() error {
	return s.refreshSessionState(context.Background(), false)
}

func (s *openCodeSession) start(parent context.Context, req LaunchRequest) error {
	xdgConfigHome := ""
	if shouldPrepareEmbeddedSkillOverlay(req) {
		overlay, err := prepareOpenCodeConfigOverlayForLaunch(
			req.AppDataDir,
			"",
			shouldShadowPlaywrightSkill(req.PlaywrightPolicy),
			shouldShadowRuntimeSkill(req),
		)
		if err != nil {
			return err
		}
		s.openCodeConfigOverlay = overlay
		xdgConfigHome = overlay
	}

	baseURL, password, v2Ready, cmd, exited, err := startOpenCodeServer(req, xdgConfigHome)
	if err != nil {
		return err
	}
	s.baseURL = baseURL
	s.password = password
	s.apiV2 = v2Ready
	s.cmd = cmd
	if err := s.detectOpenCodeAPIVersion(parent, v2Ready); err != nil {
		return err
	}

	go s.waitForExit(exited)
	if err := s.initializeSession(parent, req); err != nil {
		return err
	}
	go s.runEventLoop(parent)
	return nil
}

func (s *openCodeSession) initializeSession(parent context.Context, req LaunchRequest) error {
	ctx, cancel := context.WithTimeout(parent, openCodeRPCTimeout)
	defer cancel()

	if err := s.loadDefaultAgent(ctx); err != nil {
		s.appendSystemNotice("OpenCode agent list was unavailable; using build.")
	}
	if _, err := s.refreshModelOptions(ctx); err != nil {
		s.appendSystemNotice("OpenCode model list was unavailable during startup.")
	}

	sessionID := strings.TrimSpace(req.ResumeID)
	resumed := false
	if req.ForceNew {
		sessionID = ""
	}
	if !req.ForceNew && sessionID != "" {
		var existing openCodeSessionEnvelope
		if err := s.getJSON(ctx, "/session/"+sessionID, &existing); err == nil && strings.TrimSpace(existing.ID) != "" {
			directory := firstNonEmpty(strings.TrimSpace(existing.Directory), strings.TrimSpace(existing.Location.Directory))
			if req.RequireResumeID && !sameCleanPath(directory, req.ProjectPath) {
				return fmt.Errorf("%w: OpenCode session %s belongs to %s, not %s", ErrSessionChanged, sessionID, directory, strings.TrimSpace(req.ProjectPath))
			}
			resumed = true
		} else {
			if req.RequireResumeID {
				return fmt.Errorf("%w: OpenCode session %s is no longer available", ErrSessionChanged, sessionID)
			}
			sessionID = ""
		}
	}
	if req.RequireResumeID && sessionID != strings.TrimSpace(req.ResumeID) {
		return fmt.Errorf("%w: expected resumed OpenCode session %s, got %s", ErrSessionChanged, strings.TrimSpace(req.ResumeID), sessionID)
	}
	launchPending := strings.TrimSpace(req.PendingModel) != "" || strings.TrimSpace(req.PendingReasoning) != ""
	if sessionID == "" {
		var created openCodeSessionEnvelope
		if err := s.postJSON(ctx, "/session", nil, &created); err != nil {
			return err
		}
		sessionID = strings.TrimSpace(created.ID)
		if directory := strings.TrimSpace(created.Location.Directory); s.apiV2 && directory != "" && !sameCleanPath(directory, req.ProjectPath) {
			return fmt.Errorf("%w: created OpenCode session belongs to %s, not %s", ErrSessionChanged, directory, strings.TrimSpace(req.ProjectPath))
		}
		if sessionID == "" {
			return fmt.Errorf("opencode session create returned no session id")
		}
		if req.ForceNew {
			if err := s.ensureFreshSession(ctx, sessionID); err != nil {
				return err
			}
		}
	} else {
		if req.ForceNew {
			if err := s.ensureFreshSession(ctx, sessionID); err != nil {
				return err
			}
		}
	}

	s.mu.Lock()
	s.sessionID = sessionID
	s.started = true
	s.pendingFromLaunch = launchPending
	s.pendingModel, s.pendingReasoning = stagedModelOverride(s.model, s.reasoningEffort, req.PendingModel, req.PendingReasoning)
	s.status = ""
	s.mu.Unlock()

	if err := s.refreshSessionState(ctx, resumed); err != nil {
		return err
	}

	if resumed {
		s.appendSystemNotice("Opened existing embedded OpenCode session " + shortID(sessionID) + ".")
	} else {
		s.appendSystemNotice("Started a new embedded OpenCode session " + shortID(sessionID) + ".")
	}
	if initialInput := launchRequestInitialInput(req); !initialInput.Empty() {
		if snapshot := s.Snapshot(); snapshot.BusyExternal {
			s.appendSystemNotice("This OpenCode session is already active in another process. The embedded prompt was not sent; use /new-opencode for a separate session.")
			return nil
		}
		return s.SubmitInput(initialInput)
	}
	return nil
}

func (s *openCodeSession) ensureFreshSession(ctx context.Context, sessionID string) error {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return fmt.Errorf("ensureFreshSession called with empty sessionID")
	}
	messages, err := s.readSessionMessages(ctx, sessionID)
	if err != nil {
		return err
	}
	if len(messages) > 0 {
		return &ForceNewSessionReusedError{Provider: ProviderOpenCode, ThreadID: sessionID}
	}
	return nil
}

func (s *openCodeSession) refreshSessionState(parent context.Context, external bool) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("opencode session is closed")
	}
	sessionID := s.sessionID
	s.touchLocked()
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(parent, openCodeRPCTimeout)
	defer cancel()

	messages, err := s.readSessionMessages(ctx, sessionID)
	if err != nil {
		s.appendSystemError(err)
		return err
	}
	var statuses openCodeSessionStatusMap
	statusAvailable := s.getJSON(ctx, "/session/status", &statuses) == nil
	if err := s.refreshPendingRequests(ctx); err != nil {
		s.appendSystemNotice("OpenCode pending requests could not be refreshed.")
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	latestError, replayedModel := s.rebuildTranscriptLocked(messages)
	if replayedModel {
		s.reconcilePendingModelFromReplayedMessagesLocked()
	}
	if !statusAvailable {
		// A failed status probe is not evidence that a running turn has ended.
		// Keep the last known busy state until an authoritative event or a
		// successful status response confirms the transition.
		s.reconcileBrowserInteractiveStateLocked()
		s.mu.Unlock()
		s.notify()
		return nil
	}
	status := statuses[sessionID]
	switch status.Type {
	case "busy", "retry", "running":
		s.setBusyLocked(external)
		if s.activeTurnID == "" {
			s.activeTurnID = sessionID
		}
		if external {
			s.status = "OpenCode is active in another process"
			s.lastSystemNotice = "OpenCode is active in another process"
		} else {
			s.status = "OpenCode is working..."
		}
	default:
		wasWorking := s.busy || s.activeTurnID != "" || strings.TrimSpace(s.status) == "OpenCode is working..."
		s.clearBusyLocked()
		s.setBrowserActivityIdleLocked()
		if latestError != "" {
			s.resolveBrowserHandoffLocked()
			s.lastError = latestError
			s.lastSystemNotice = latestError
			s.status = latestError
		} else {
			s.lastError = ""
			if !external && wasWorking {
				s.status = "Turn completed"
				s.lastSystemNotice = "Turn completed"
			}
		}
		if external && latestError == "" {
			s.status = "OpenCode session ready"
			s.lastSystemNotice = "OpenCode session ready"
		}
	}
	s.reconcileBrowserInteractiveStateLocked()
	s.mu.Unlock()
	s.notify()
	return nil
}

func (s *openCodeSession) readSessionMessages(ctx context.Context, sessionID string) ([]openCodeMessage, error) {
	if !s.apiV2 {
		var messages []openCodeMessage
		if err := s.getJSON(ctx, "/session/"+sessionID+"/message", &messages); err != nil {
			return nil, err
		}
		return messages, nil
	}
	path := "/session/" + url.PathEscape(sessionID) + "/message"
	messages := make([]openCodeV2Message, 0, 100)
	cursor := ""
	for pageIndex := 0; pageIndex < 1000; pageIndex++ {
		query := url.Values{"limit": {"100"}}
		if cursor != "" {
			query.Set("cursor", cursor)
		} else {
			query.Set("order", "asc")
		}
		pagePath := path + "?" + query.Encode()
		requestPath := s.apiPath(pagePath)
		page, next, err := s.getOpenCodeV2MessagePage(ctx, requestPath)
		if err != nil {
			return nil, err
		}
		messages = append(messages, page...)
		if next == "" || next == cursor || len(page) == 0 {
			break
		}
		cursor = next
	}
	return normalizeOpenCodeV2Messages(messages), nil
}

func (s *openCodeSession) getOpenCodeV2MessagePage(parent context.Context, requestPath string) ([]openCodeV2Message, string, error) {
	ctx, cancel := context.WithTimeout(parent, openCodeRPCTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL+requestPath, nil)
	if err != nil {
		return nil, "", err
	}
	s.authorize(req)
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return nil, "", fmt.Errorf("GET %s: %s: %s", requestPath, resp.Status, strings.TrimSpace(string(body)))
	}
	var envelope struct {
		Data   json.RawMessage `json:"data"`
		Cursor struct {
			Next string `json:"next"`
		} `json:"cursor"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
		return nil, "", err
	}
	data := envelope.Data
	if len(data) == 0 {
		return nil, "", errors.New("OpenCode v2 message page has no data")
	}
	var messages []openCodeV2Message
	if err := json.Unmarshal(data, &messages); err != nil {
		return nil, "", err
	}
	return messages, strings.TrimSpace(envelope.Cursor.Next), nil
}

func normalizeOpenCodeV2Messages(messages []openCodeV2Message) []openCodeMessage {
	out := make([]openCodeMessage, 0, len(messages))
	for _, message := range messages {
		info := openCodeMessageInfo{
			ID:         strings.TrimSpace(message.ID),
			SessionID:  strings.TrimSpace(message.SessionID),
			Role:       strings.TrimSpace(message.Type),
			ProviderID: strings.TrimSpace(message.Model.ProviderID),
			ModelID:    firstNonEmpty(strings.TrimSpace(message.Model.ModelID), strings.TrimSpace(message.Model.ID)),
			Agent:      strings.TrimSpace(message.Agent),
			Path:       message.Path,
			Time:       message.Time,
			Tokens:     message.Tokens,
			Error:      message.Error,
		}
		parts := make([]json.RawMessage, 0, len(message.Content)+len(message.Files)+1)
		ordinals := make(map[string]int)
		appendPart := func(part json.RawMessage) {
			var header struct {
				Type string `json:"type"`
			}
			_ = json.Unmarshal(part, &header)
			partType := strings.ToLower(strings.TrimSpace(header.Type))
			ordinal := ordinals[partType]
			ordinals[partType]++
			parts = append(parts, normalizeOpenCodeV2Part(part, message.SessionID, message.ID, ordinal))
		}
		if strings.EqualFold(strings.TrimSpace(message.Type), "user") {
			if strings.TrimSpace(message.Text) != "" {
				raw, _ := json.Marshal(map[string]string{"type": "text", "text": message.Text})
				appendPart(raw)
			}
			for _, file := range message.Files {
				appendPart(file)
			}
		} else {
			for _, part := range message.Content {
				appendPart(part)
			}
		}
		out = append(out, openCodeMessage{Info: info, Parts: parts})
	}
	return out
}

func normalizeOpenCodeV2Part(raw json.RawMessage, sessionID, messageID string, ordinal int) json.RawMessage {
	var part map[string]json.RawMessage
	if json.Unmarshal(raw, &part) != nil {
		return raw
	}
	var partType, name, id string
	_ = json.Unmarshal(part["type"], &partType)
	_ = json.Unmarshal(part["name"], &name)
	_ = json.Unmarshal(part["id"], &id)
	if id == "" {
		id = openCodeV2TranscriptPartID(messageID, partType, ordinal)
	}
	part["id"], _ = json.Marshal(id)
	part["sessionID"], _ = json.Marshal(sessionID)
	part["messageID"], _ = json.Marshal(messageID)
	if strings.EqualFold(partType, "tool") && name != "" {
		part["tool"], _ = json.Marshal(name)
		delete(part, "name")
	}
	encoded, err := json.Marshal(part)
	if err != nil {
		return raw
	}
	return encoded
}

func openCodeV2TranscriptPartID(messageID, partType string, ordinal int) string {
	messageID = strings.TrimSpace(messageID)
	partType = strings.ToLower(strings.TrimSpace(partType))
	if partType == "text" || partType == "reasoning" {
		return fmt.Sprintf("%s:%s:%d", messageID, partType, ordinal)
	}
	return fmt.Sprintf("%s:%d", messageID, ordinal)
}

func (s *openCodeSession) loadDefaultAgent(ctx context.Context) error {
	var agents openCodeAgents
	if err := s.getJSON(ctx, "/agent", &agents); err != nil {
		return err
	}
	chosen := openCodeDefaultAgent
	for _, agent := range agents {
		if strings.EqualFold(strings.TrimSpace(agent.Name), openCodeDefaultAgent) {
			chosen = openCodeDefaultAgent
			break
		}
		if chosen == openCodeDefaultAgent && strings.TrimSpace(agent.Name) != "" && strings.EqualFold(strings.TrimSpace(agent.Mode), "primary") {
			chosen = strings.TrimSpace(agent.Name)
		}
	}
	s.mu.Lock()
	s.agent = chosen
	s.mu.Unlock()
	return nil
}

func (s *openCodeSession) refreshModelOptions(ctx context.Context) ([]ModelOption, error) {
	if s.apiV2 {
		return s.refreshModelOptionsV2(ctx)
	}
	var response openCodeProvidersResponse
	if err := s.getJSON(ctx, "/config/providers", &response); err != nil {
		return nil, err
	}

	models := make([]ModelOption, 0, 64)
	index := make(map[string]ModelOption)
	for _, provider := range response.Providers {
		defaultModel := strings.TrimSpace(response.Default[strings.TrimSpace(provider.ID)])
		for _, model := range provider.Models {
			if strings.TrimSpace(model.ID) == "" || strings.EqualFold(strings.TrimSpace(model.Status), "deprecated") {
				continue
			}
			option := ModelOption{
				ID:                        qualifiedOpenCodeModelKey(provider.ID, model.ID),
				Model:                     qualifiedOpenCodeModelKey(provider.ID, model.ID),
				DisplayName:               firstNonEmpty(strings.TrimSpace(provider.Name)+" / "+strings.TrimSpace(model.Name), qualifiedOpenCodeModelKey(provider.ID, model.ID)),
				Description:               strings.TrimSpace(model.Description),
				DefaultReasoningEffort:    openCodeDefaultReasoningEffort(model),
				SupportsPersonality:       false,
				IsDefault:                 strings.EqualFold(strings.TrimSpace(model.ID), defaultModel),
				SupportedReasoningEfforts: openCodeReasoningOptions(model),
			}
			if option.Description == "" {
				option.Description = strings.TrimSpace(provider.Name)
			}
			models = append(models, option)
			index[option.Model] = option
		}
	}
	sort.SliceStable(models, func(i, j int) bool {
		if models[i].IsDefault != models[j].IsDefault {
			return models[i].IsDefault
		}
		return strings.ToLower(models[i].DisplayName) < strings.ToLower(models[j].DisplayName)
	})

	s.mu.Lock()
	s.modelOptions = append([]ModelOption(nil), models...)
	s.modelOptionsByKey = index
	if s.model != "" && s.reasoningEffort == "" {
		if option, ok := index[s.model]; ok {
			s.reasoningEffort = firstNonEmpty(strings.TrimSpace(s.reasoningEffort), strings.TrimSpace(option.DefaultReasoningEffort))
		}
	}
	s.mu.Unlock()
	return models, nil
}

func (s *openCodeSession) refreshModelOptionsV2(ctx context.Context) ([]ModelOption, error) {
	directory := url.QueryEscape(strings.TrimSpace(s.projectPath))
	var providers []openCodeV2Provider
	providerErr := s.getJSON(ctx, "/provider?directory="+directory, &providers)
	providerNames := make(map[string]string, len(providers))
	if providerErr == nil {
		for _, provider := range providers {
			id := strings.TrimSpace(provider.ID)
			if id != "" {
				providerNames[id] = strings.TrimSpace(provider.Name)
			}
		}
	}
	var discovered []openCodeProviderModel
	if err := s.getJSON(ctx, "/model?directory="+directory, &discovered); err != nil {
		return nil, err
	}
	var defaults struct {
		ProviderID string `json:"providerID"`
		ModelID    string `json:"modelID"`
		ID         string `json:"id"`
		Model      struct {
			ProviderID string `json:"providerID"`
			ModelID    string `json:"modelID"`
			ID         string `json:"id"`
		} `json:"model"`
	}
	_ = s.getJSON(ctx, "/model/default?directory="+directory, &defaults)
	defaultProvider := firstNonEmpty(strings.TrimSpace(defaults.ProviderID), strings.TrimSpace(defaults.Model.ProviderID))
	defaultModel := firstNonEmpty(strings.TrimSpace(defaults.ModelID), strings.TrimSpace(defaults.ID), strings.TrimSpace(defaults.Model.ModelID), strings.TrimSpace(defaults.Model.ID))
	models := make([]ModelOption, 0, len(discovered))
	index := make(map[string]ModelOption, len(discovered))
	for _, model := range discovered {
		providerID := strings.TrimSpace(model.ProviderID)
		modelID := strings.TrimSpace(model.ID)
		if providerID == "" || modelID == "" || strings.EqualFold(strings.TrimSpace(model.Status), "deprecated") {
			continue
		}
		key := qualifiedOpenCodeModelKey(providerID, modelID)
		providerName := firstNonEmpty(providerNames[providerID], providerID)
		modelName := firstNonEmpty(strings.TrimSpace(model.Name), modelID)
		option := ModelOption{
			ID:                        key,
			Model:                     key,
			DisplayName:               firstNonEmpty(providerName+" / "+modelName, key),
			Description:               strings.TrimSpace(model.Description),
			DefaultReasoningEffort:    openCodeDefaultReasoningEffort(model),
			SupportsPersonality:       false,
			IsDefault:                 strings.EqualFold(providerID, defaultProvider) && strings.EqualFold(modelID, defaultModel),
			SupportedReasoningEfforts: openCodeReasoningOptions(model),
		}
		if option.Description == "" && providerName != providerID {
			option.Description = providerName
		}
		models = append(models, option)
		index[key] = option
	}
	sort.SliceStable(models, func(i, j int) bool {
		if models[i].IsDefault != models[j].IsDefault {
			return models[i].IsDefault
		}
		return strings.ToLower(models[i].DisplayName) < strings.ToLower(models[j].DisplayName)
	})
	s.mu.Lock()
	s.modelOptions = append([]ModelOption(nil), models...)
	s.modelOptionsByKey = index
	if s.model != "" && s.reasoningEffort == "" {
		if option, ok := index[s.model]; ok {
			s.reasoningEffort = strings.TrimSpace(option.DefaultReasoningEffort)
		}
	}
	s.mu.Unlock()
	return models, nil
}

func (s *openCodeSession) refreshPendingRequests(ctx context.Context) error {
	var permissions []openCodePermissionRequest
	if err := s.getJSON(ctx, "/permission", &permissions); err != nil {
		return err
	}
	var questions []*ToolInputRequest
	if s.apiV2 {
		var forms []openCodeV2Form
		if err := s.getJSON(ctx, "/question", &forms); err == nil {
			for _, form := range forms {
				if request := mapOpenCodeV2Form(form); request != nil {
					questions = append(questions, request)
				}
			}
		}
	} else {
		var legacy []openCodeQuestionRequest
		if err := s.getJSON(ctx, "/question", &legacy); err != nil {
			return err
		}
		for _, request := range legacy {
			questions = append(questions, mapOpenCodeQuestion(request))
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	sessionID := s.sessionID
	s.pendingApproval = nil
	for _, request := range permissions {
		if strings.TrimSpace(request.SessionID) != sessionID {
			continue
		}
		s.pendingApproval = mapOpenCodePermission(request)
		break
	}

	s.pendingToolInput = nil
	for _, request := range questions {
		if strings.TrimSpace(request.ThreadID) != sessionID {
			continue
		}
		s.pendingToolInput = request
		break
	}
	s.reconcileBrowserInteractiveStateLocked()
	return nil
}

func (s *openCodeSession) rebuildTranscriptLocked(messages []openCodeMessage) (string, bool) {
	resolvedBrowserHandoffs := s.browserHandoffResolved
	if resolvedBrowserHandoffs == nil {
		resolvedBrowserHandoffs = make(map[string]struct{})
	}
	s.entries = nil
	s.entryIndex = make(map[string]int)
	s.messageRole = make(map[string]string)
	s.partKind = make(map[string]TranscriptKind)
	s.partType = make(map[string]string)
	s.browserHandoffPending = false
	s.browserHandoffAt = time.Time{}
	s.browserHandoffPartID = ""
	s.browserHandoffResolved = resolvedBrowserHandoffs
	s.browserAttentionMessage = ""
	s.browserActivity = browserctl.DefaultSessionActivity(s.playwrightPolicy)
	s.currentBrowserPageURL = ""
	s.invalidateTranscriptCacheLocked()

	latestError := ""
	replayedModel := false
	for _, message := range messages {
		if strings.EqualFold(strings.TrimSpace(message.Info.Role), "assistant") {
			if modelKey := qualifiedOpenCodeModelKey(message.Info.ProviderID, message.Info.ModelID); modelKey != "" {
				replayedModel = true
			}
		}
		if errorSummary := s.applyMessageInfoLocked(message.Info); errorSummary != "" {
			latestError = errorSummary
		} else {
			latestError = ""
		}
		for _, rawPart := range message.Parts {
			s.applyPartLocked(message.Info.Role, rawPart, true)
		}
	}
	return latestError, replayedModel
}

func (s *openCodeSession) reconcilePendingModelFromReplayedMessagesLocked() {
	if !s.pendingFromLaunch {
		return
	}

	pendingModel := strings.TrimSpace(s.pendingModel)
	if pendingModel == "" {
		s.pendingFromLaunch = false
		return
	}

	if strings.EqualFold(strings.TrimSpace(s.model), pendingModel) {
		s.pendingFromLaunch = false
		s.pendingModel = ""
		s.pendingReasoning = ""
		return
	}

	s.pendingModel = ""
	s.pendingReasoning = ""
	s.pendingFromLaunch = false
}

func (s *openCodeSession) applyMessageInfoLocked(info openCodeMessageInfo) string {
	messageID := strings.TrimSpace(info.ID)
	if messageID != "" {
		s.messageRole[messageID] = strings.TrimSpace(info.Role)
	}
	if strings.EqualFold(strings.TrimSpace(info.Role), "user") {
		s.resolveBrowserHandoffLocked()
	}
	if summary, detail := renderOpenCodeMessageError(info); summary != "" {
		s.resolveBrowserHandoffLocked()
		s.upsertItemEntryLocked(messageID, TranscriptError, detail)
		return summary
	}
	if strings.EqualFold(strings.TrimSpace(info.Role), "assistant") {
		if modelKey := qualifiedOpenCodeModelKey(info.ProviderID, info.ModelID); modelKey != "" {
			s.model = modelKey
			s.modelProvider = strings.TrimSpace(info.ProviderID)
			if option, ok := s.modelOptionsByKey[modelKey]; ok && s.reasoningEffort == "" {
				s.reasoningEffort = strings.TrimSpace(option.DefaultReasoningEffort)
			}
		}
		if cwd := firstNonEmpty(strings.TrimSpace(info.Path.CWD), strings.TrimSpace(info.Path.Root)); cwd != "" {
			s.currentCWD = cwd
		}
		if strings.TrimSpace(info.Agent) != "" {
			s.agent = strings.TrimSpace(info.Agent)
		}
		if info.Time.Completed == 0 && messageID != "" {
			s.activeTurnID = messageID
		}
		if info.Tokens != nil && info.Tokens.Total > 0 {
			s.tokenUsage = &threadTokenUsage{
				Last: tokenUsageBreakdown{
					CachedInputTokens:     info.Tokens.Cache.Read,
					InputTokens:           info.Tokens.Input,
					OutputTokens:          info.Tokens.Output,
					ReasoningOutputTokens: info.Tokens.Reasoning,
					TotalTokens:           info.Tokens.Total,
				},
				Total: tokenUsageBreakdown{
					CachedInputTokens:     info.Tokens.Cache.Read,
					InputTokens:           info.Tokens.Input,
					OutputTokens:          info.Tokens.Output,
					ReasoningOutputTokens: info.Tokens.Reasoning,
					TotalTokens:           info.Tokens.Total,
				},
			}
		}
	}
	return ""
}

func (s *openCodeSession) setBrowserActivityIdleLocked() {
	if s.browserHandoffPending {
		s.setBrowserHandoffWaitingLocked()
		return
	}
	activity := browserctl.DefaultSessionActivity(s.playwrightPolicy)
	activity.LastEventAt = s.browserActivity.Normalize().LastEventAt
	s.browserActivity = activity.Normalize()
}

func isOpenCodeManagedBrowserAttentionTool(rawTool string) bool {
	serverName, toolName := openCodeMCPToolCallInfo(rawTool)
	return serverName == "lcr_runtime" && toolName == "request_browser_attention"
}

func (s *openCodeSession) setBrowserHandoffWaitingLocked() {
	activity := browserctl.DefaultSessionActivity(s.playwrightPolicy)
	activity.State = browserctl.SessionActivityStateWaitingForUser
	activity.ServerName = "playwright"
	activity.ToolName = "browser_handoff"
	activity.AttentionMessage = s.browserAttentionMessage
	activity.LastEventAt = s.browserHandoffAt
	s.browserActivity = activity.Normalize()
}

func (s *openCodeSession) resolveBrowserHandoffLocked() {
	partID := strings.TrimSpace(s.browserHandoffPartID)
	if !s.browserHandoffPending && partID == "" {
		return
	}
	if partID != "" {
		if s.browserHandoffResolved == nil {
			s.browserHandoffResolved = make(map[string]struct{})
		}
		s.browserHandoffResolved[partID] = struct{}{}
	}
	s.browserHandoffPending = false
	s.browserHandoffAt = time.Time{}
	s.browserHandoffPartID = ""
	s.browserAttentionMessage = ""
	s.setBrowserActivityIdleLocked()
}

func (s *openCodeSession) applyBrowserAttentionToolStateLocked(raw json.RawMessage) {
	var payload struct {
		Type  string `json:"type"`
		ID    string `json:"id"`
		Tool  string `json:"tool"`
		State struct {
			Status  string          `json:"status"`
			IsError bool            `json:"isError"`
			Input   json.RawMessage `json:"input"`
			Output  json.RawMessage `json:"output"`
			Result  json.RawMessage `json:"result"`
		} `json:"state"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil || strings.TrimSpace(payload.Type) != "tool" {
		return
	}
	if !isOpenCodeManagedBrowserAttentionTool(payload.Tool) {
		return
	}

	partID := strings.TrimSpace(payload.ID)
	if partID != "" {
		if _, resolved := s.browserHandoffResolved[partID]; resolved {
			return
		}
	}

	switch strings.TrimSpace(payload.State.Status) {
	case "completed":
		if payload.State.IsError || openCodeStructuredToolResultIsError(payload.State.Output) || openCodeStructuredToolResultIsError(payload.State.Result) {
			if partID == "" || strings.TrimSpace(s.browserHandoffPartID) == partID {
				s.resolveBrowserHandoffLocked()
			} else if partID != "" {
				if s.browserHandoffResolved == nil {
					s.browserHandoffResolved = make(map[string]struct{})
				}
				s.browserHandoffResolved[partID] = struct{}{}
			}
			return
		}
		if s.browserHandoffPending && strings.TrimSpace(s.browserHandoffPartID) == partID {
			return
		}
		s.browserHandoffPending = true
		s.browserHandoffAt = time.Now()
		s.browserHandoffPartID = partID
		s.browserAttentionMessage = openCodeBrowserAttentionMessage(payload.State.Input)
		s.status = "Browser needs attention"
		s.lastSystemNotice = "OpenCode requested browser input"
		s.setBrowserHandoffWaitingLocked()
	case "error", "failed":
		if partID != "" {
			if s.browserHandoffResolved == nil {
				s.browserHandoffResolved = make(map[string]struct{})
			}
			s.browserHandoffResolved[partID] = struct{}{}
		}
		if partID == "" || strings.TrimSpace(s.browserHandoffPartID) == partID {
			s.resolveBrowserHandoffLocked()
		}
	}
}

func openCodeBrowserAttentionMessage(raw json.RawMessage) string {
	var input struct {
		Message string `json:"message"`
	}
	if err := json.Unmarshal(raw, &input); err == nil {
		if message := strings.TrimSpace(input.Message); message != "" {
			return message
		}
	}
	return "Complete the requested step in the managed browser."
}

func openCodeStructuredToolResultIsError(raw json.RawMessage) bool {
	raw = json.RawMessage(bytes.TrimSpace(raw))
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return false
	}
	var envelope struct {
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(raw, &envelope); err == nil && envelope.IsError {
		return true
	}
	var encoded string
	if err := json.Unmarshal(raw, &encoded); err != nil {
		return false
	}
	encoded = strings.TrimSpace(encoded)
	if encoded == "" || !json.Valid([]byte(encoded)) {
		return false
	}
	return openCodeStructuredToolResultIsError(json.RawMessage(encoded))
}

func (s *openCodeSession) reconcileBrowserInteractiveStateLocked() {
	activity := s.browserActivity.Normalize()
	if !activity.Enabled() {
		s.browserActivity = activity
		return
	}
	if s.browserHandoffPending {
		s.setBrowserHandoffWaitingLocked()
		return
	}

	browserRelevant := activity.SourceLabel() != "" || strings.TrimSpace(s.currentBrowserPageURL) != ""
	waitingForUser := s.pendingToolInput != nil

	switch {
	case waitingForUser && browserRelevant:
		activity.State = browserctl.SessionActivityStateWaitingForUser
	case activity.State == browserctl.SessionActivityStateWaitingForUser && browserRelevant && (s.busy || strings.TrimSpace(s.activeTurnID) != ""):
		activity.State = browserctl.SessionActivityStateActive
	case activity.State == browserctl.SessionActivityStateWaitingForUser:
		idle := browserctl.DefaultSessionActivity(s.playwrightPolicy)
		idle.LastEventAt = activity.LastEventAt
		activity = idle
	}

	s.browserActivity = activity.Normalize()
}

func normalizeOpenCodePlaywrightToolName(rawTool string) string {
	toolName := strings.ToLower(strings.TrimSpace(rawTool))
	switch {
	case strings.HasPrefix(toolName, "playwright_"):
		toolName = strings.TrimPrefix(toolName, "playwright_")
	case strings.HasPrefix(toolName, "browser_"):
	default:
		return ""
	}
	if !browserctl.IsPlaywrightToolCall("playwright", toolName) {
		return ""
	}
	return toolName
}

func decodeOpenCodeToolStateURL(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var payload struct {
		URL     string `json:"url"`
		PageURL string `json:"pageURL"`
	}
	if err := json.Unmarshal(raw, &payload); err == nil {
		if url := strings.TrimSpace(payload.URL); url != "" {
			return url
		}
		return strings.TrimSpace(payload.PageURL)
	}
	return ""
}

func extractOpenCodeOutputPageURL(raw json.RawMessage) string {
	if url := decodeOpenCodeToolStateURL(raw); url != "" {
		return url
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return ""
	}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "Page URL:") {
			continue
		}
		return strings.TrimSpace(strings.TrimPrefix(line, "Page URL:"))
	}
	return ""
}

func (s *openCodeSession) applyPlaywrightToolStateLocked(raw json.RawMessage) {
	var payload struct {
		Type  string `json:"type"`
		Tool  string `json:"tool"`
		State struct {
			Status string          `json:"status"`
			Input  json.RawMessage `json:"input"`
			Output json.RawMessage `json:"output"`
		} `json:"state"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return
	}
	if !strings.EqualFold(strings.TrimSpace(payload.Type), "tool") {
		return
	}

	toolName := normalizeOpenCodePlaywrightToolName(payload.Tool)
	if toolName == "" {
		return
	}

	activity := browserctl.DefaultSessionActivity(s.playwrightPolicy)
	activity.State = browserctl.SessionActivityStateActive
	activity.ServerName = "playwright"
	activity.ToolName = toolName
	activity.LastEventAt = time.Now()
	s.browserActivity = activity.Normalize()

	if pageURL := extractOpenCodeOutputPageURL(payload.State.Output); pageURL != "" {
		s.currentBrowserPageURL = pageURL
	} else if pageURL := decodeOpenCodeToolStateURL(payload.State.Input); pageURL != "" {
		s.currentBrowserPageURL = pageURL
	}

	if strings.EqualFold(toolName, "browser_close") {
		s.currentBrowserPageURL = ""
	}

	s.reconcileBrowserInteractiveStateLocked()
}

func (s *openCodeSession) applyPartLocked(role string, raw json.RawMessage, replace bool) {
	var header openCodePartHeader
	if err := json.Unmarshal(raw, &header); err != nil {
		return
	}
	if strings.TrimSpace(header.SessionID) != "" && strings.TrimSpace(header.SessionID) != s.sessionID {
		return
	}
	kind, text := renderOpenCodePart(role, raw)
	partID := strings.TrimSpace(header.ID)
	partType := strings.TrimSpace(header.Type)
	if partID != "" {
		s.partKind[partID] = kind
		s.partType[partID] = partType
	}
	if strings.EqualFold(partType, "tool") {
		var payload struct {
			Tool string `json:"tool"`
		}
		if err := json.Unmarshal(raw, &payload); err == nil {
			s.recordOpenCodeMCPToolUsageLocked(partID, payload.Tool)
		}
	}
	s.applyPlaywrightToolStateLocked(raw)
	s.applyBrowserAttentionToolStateLocked(raw)
	if strings.TrimSpace(text) == "" {
		return
	}
	if replace {
		s.mergeHistoryItemLocked(partID, kind, text)
		return
	}
	s.upsertItemEntryLocked(partID, kind, text)
}

func (s *openCodeSession) runEventLoop(parent context.Context) {
	streamInterrupted := false
	reconnectDelay := openCodeReconnectDelay
	for {
		if s.isClosed() {
			return
		}
		err := s.consumeEventStream(parent)
		if s.isClosed() {
			return
		}
		if err == nil {
			if streamInterrupted {
				s.markEventStreamRecovered()
				streamInterrupted = false
			}
			reconnectDelay = openCodeReconnectDelay
			time.Sleep(jitteredReconnectDelay(reconnectDelay))
			continue
		}
		streamInterrupted = true
		s.markEventStreamInterrupted(fmt.Errorf("opencode event stream error: %w", err))
		reconnectDelay *= 2
		if reconnectDelay > openCodeMaxReconnectDelay {
			reconnectDelay = openCodeMaxReconnectDelay
		}
		time.Sleep(jitteredReconnectDelay(reconnectDelay))
	}
}

func jitteredReconnectDelay(base time.Duration) time.Duration {
	if base <= 0 {
		return base
	}
	jitterRange := base / 5
	if jitterRange <= 0 {
		return base
	}
	offset := time.Now().UnixNano()%(int64(jitterRange)*2+1) - int64(jitterRange)
	jittered := int64(base) + offset
	if jittered < int64(openCodeReconnectDelay) {
		return openCodeReconnectDelay
	}
	return time.Duration(jittered)
}

func (s *openCodeSession) consumeEventStream(parent context.Context) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	requestPath := s.apiPath("/event")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL+requestPath, nil)
	if err != nil {
		return err
	}
	s.authorize(req)
	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: unexpected status %s", requestPath, resp.Status)
	}

	reader := bufio.NewReader(resp.Body)
	var dataLines []string
	for {
		line, err := reader.ReadString('\n')
		if line != "" {
			line = strings.TrimRight(line, "\r\n")
			if line == "" {
				if len(dataLines) > 0 {
					s.handleEventData(strings.Join(dataLines, "\n"))
					dataLines = dataLines[:0]
				}
			} else if strings.HasPrefix(line, "data:") {
				dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
			}
		}
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}

func (s *openCodeSession) handleEventData(raw string) {
	var event openCodeEvent
	if err := json.Unmarshal([]byte(raw), &event); err != nil {
		return
	}
	if s.apiV2 {
		s.handleOpenCodeV2Event(event)
		return
	}
	if len(event.Properties) == 0 {
		event.Properties = event.Data
	}
	switch event.Type {
	case "server.connected", "server.heartbeat", "file.watcher.updated":
		return
	case "session.status":
		var payload openCodeEventSessionStatus
		if err := json.Unmarshal(event.Properties, &payload); err != nil {
			return
		}
		if strings.TrimSpace(payload.SessionID) != s.sessionID {
			return
		}
		s.mu.Lock()
		s.touchBusyLocked()
		shouldRefresh := false
		switch payload.Status.Type {
		case "busy", "retry":
			s.setBusyLocked(false)
			if s.activeTurnID == "" {
				s.activeTurnID = s.sessionID
			}
			s.status = "OpenCode is working..."
		default:
			shouldRefresh = s.markIdleLocked()
		}
		s.mu.Unlock()
		if shouldRefresh {
			_ = s.refreshSessionState(context.Background(), false)
			return
		}
		s.notify()
	case "session.idle":
		var payload struct {
			SessionID string `json:"sessionID"`
		}
		if err := json.Unmarshal(event.Properties, &payload); err != nil {
			return
		}
		if strings.TrimSpace(payload.SessionID) != s.sessionID {
			return
		}
		s.mu.Lock()
		s.touchLocked()
		shouldRefresh := s.markIdleLocked()
		s.mu.Unlock()
		if shouldRefresh {
			_ = s.refreshSessionState(context.Background(), false)
			return
		}
		_ = s.refreshPendingRequests(context.Background())
		s.notify()
	case "message.updated":
		var payload openCodeEventMessageUpdated
		if err := json.Unmarshal(event.Properties, &payload); err != nil {
			return
		}
		if strings.TrimSpace(payload.Info.SessionID) != s.sessionID {
			return
		}
		s.mu.Lock()
		s.touchBusyLocked()
		if errorSummary := s.applyMessageInfoLocked(payload.Info); errorSummary != "" {
			s.lastError = errorSummary
			s.lastSystemNotice = errorSummary
			s.status = errorSummary
		}
		s.mu.Unlock()
		s.notify()
	case "message.part.updated":
		var payload openCodeEventPartUpdated
		if err := json.Unmarshal(event.Properties, &payload); err != nil {
			return
		}
		var header openCodePartHeader
		if err := json.Unmarshal(payload.Part, &header); err != nil {
			return
		}
		if strings.TrimSpace(header.SessionID) != s.sessionID {
			return
		}
		s.mu.Lock()
		s.touchBusyLocked()
		role := s.messageRole[strings.TrimSpace(header.MessageID)]
		s.applyPartLocked(role, payload.Part, true)
		s.mu.Unlock()
		s.notify()
	case "message.part.delta":
		var payload openCodeEventPartDelta
		if err := json.Unmarshal(event.Properties, &payload); err != nil {
			return
		}
		if strings.TrimSpace(payload.SessionID) != s.sessionID || !strings.EqualFold(strings.TrimSpace(payload.Field), "text") {
			return
		}
		s.mu.Lock()
		s.touchBusyLocked()
		role := s.messageRole[strings.TrimSpace(payload.MessageID)]
		kind := s.partKind[strings.TrimSpace(payload.PartID)]
		if kind == "" {
			if strings.EqualFold(strings.TrimSpace(role), "user") {
				kind = TranscriptUser
			} else {
				kind = TranscriptAgent
			}
		}
		s.appendDeltaToItemLocked(strings.TrimSpace(payload.PartID), kind, payload.Delta)
		s.mu.Unlock()
		s.notify()
	default:
		if strings.Contains(event.Type, "permission") || strings.Contains(event.Type, "question") {
			_ = s.refreshPendingRequests(context.Background())
			s.notify()
		}
	}
}

func (s *openCodeSession) handleOpenCodeV2Event(event openCodeEvent) {
	raw := event.Data
	if len(raw) == 0 {
		raw = event.Properties
	}
	var payload openCodeV2EventPayload
	if json.Unmarshal(raw, &payload) != nil {
		return
	}
	if payload.SessionID != "" && strings.TrimSpace(payload.SessionID) != s.sessionID {
		return
	}
	if payload.SessionID == "" && event.Location.Directory != "" && !sameCleanPath(event.Location.Directory, s.projectPath) {
		return
	}
	switch event.Type {
	case "server.connected", "server.heartbeat", "file.watcher.updated", "session.reasoning.delta":
		return
	case "session.execution.started":
		s.mu.Lock()
		s.touchBusyLocked()
		if s.activeTurnID == "" {
			s.activeTurnID = s.sessionID
		}
		s.status = "OpenCode is working..."
		s.mu.Unlock()
		s.notify()
	case "session.text.delta", "session.text.ended":
		messageID := firstNonEmpty(strings.TrimSpace(payload.AssistantMessageID), strings.TrimSpace(payload.MessageID))
		if messageID == "" {
			return
		}
		itemID := openCodeV2TranscriptPartID(messageID, "text", payload.Ordinal)
		s.mu.Lock()
		s.touchBusyLocked()
		s.messageRole[messageID] = "assistant"
		if event.Type == "session.text.delta" {
			s.partKind[itemID] = TranscriptAgent
			s.appendDeltaToItemLocked(itemID, TranscriptAgent, payload.Delta)
		} else {
			s.mergeHistoryItemLocked(itemID, TranscriptAgent, payload.Text)
		}
		s.mu.Unlock()
		s.notify()
	case "session.tool.input.started", "session.tool.input.delta", "session.tool.input.ended",
		"session.tool.called", "session.tool.progress", "session.tool.success", "session.tool.failed":
		s.applyOpenCodeV2ToolEvent(event.Type, payload)
	case "session.tool.updated", "session.part.updated":
		if len(payload.Part) == 0 {
			_ = s.refreshSessionState(context.Background(), false)
			return
		}
		normalized := normalizeOpenCodeV2Part(payload.Part, payload.SessionID, payload.MessageID, 0)
		var header openCodePartHeader
		if json.Unmarshal(normalized, &header) != nil || header.SessionID != s.sessionID {
			return
		}
		s.mu.Lock()
		s.touchBusyLocked()
		role := s.messageRole[header.MessageID]
		s.applyPartLocked(role, normalized, true)
		s.mu.Unlock()
		s.notify()
	case "session.status":
		var status openCodeStatus
		if len(payload.Status) > 0 {
			_ = json.Unmarshal(payload.Status, &status)
			if status.Type == "" {
				_ = json.Unmarshal(payload.Status, &status.Type)
			}
		}
		s.mu.Lock()
		s.touchLocked()
		switch strings.ToLower(strings.TrimSpace(status.Type)) {
		case "busy", "running", "retry", "working":
			s.setBusyLocked(false)
			if s.activeTurnID == "" {
				s.activeTurnID = s.sessionID
			}
			s.status = "OpenCode is working..."
			s.mu.Unlock()
			s.notify()
		default:
			shouldRefresh := s.markIdleLocked()
			s.mu.Unlock()
			if shouldRefresh {
				_ = s.refreshSessionState(context.Background(), false)
			} else {
				s.notify()
			}
		}
	case "session.idle", "session.execution.completed":
		if payload.SessionID == "" || strings.TrimSpace(payload.SessionID) == s.sessionID {
			_ = s.refreshSessionState(context.Background(), false)
		}
	case "session.execution.succeeded", "session.execution.failed", "session.execution.interrupted":
		if payload.SessionID == "" || strings.TrimSpace(payload.SessionID) == s.sessionID {
			_ = s.refreshSessionState(context.Background(), false)
			s.finishOpenCodeV2Execution(event.Type, payload)
		}
	case "form.created":
		form := payload.Form
		if form.SessionID == "" {
			form.SessionID = payload.SessionID
		}
		if request := mapOpenCodeV2Form(form); request != nil {
			s.mu.Lock()
			s.pendingToolInput = request
			s.reconcileBrowserInteractiveStateLocked()
			s.mu.Unlock()
			s.notify()
		}
	case "form.replied", "form.cancelled", "permission.asked", "permission.replied":
		_ = s.refreshPendingRequests(context.Background())
		s.notify()
	case "session.message.updated", "message.updated":
		_ = s.refreshSessionState(context.Background(), false)
	}
}

func (s *openCodeSession) finishOpenCodeV2Execution(eventType string, payload openCodeV2EventPayload) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.touchLocked()
	s.clearBusyLocked()
	s.setBrowserActivityIdleLocked()
	s.resolveBrowserHandoffLocked()
	switch eventType {
	case "session.execution.succeeded":
		s.lastError = ""
		s.status = "Turn completed"
		s.lastSystemNotice = "Turn completed"
	case "session.execution.failed":
		message := openCodeV2ExecutionErrorMessage(payload.Error)
		if message == "" {
			message = "OpenCode execution failed"
		} else {
			message = "OpenCode execution failed: " + message
		}
		s.lastError = message
		s.status = message
		s.lastSystemNotice = message
	case "session.execution.interrupted":
		message := "OpenCode turn interrupted"
		if reason := strings.TrimSpace(payload.Reason); reason != "" {
			message += ": " + reason
		}
		s.lastError = ""
		s.status = message
		s.lastSystemNotice = message
	}
	s.reconcileBrowserInteractiveStateLocked()
	s.mu.Unlock()
	s.notify()
}

func openCodeV2ExecutionErrorMessage(raw json.RawMessage) string {
	if len(raw) == 0 || strings.TrimSpace(string(raw)) == "null" {
		return ""
	}
	var message string
	if json.Unmarshal(raw, &message) == nil {
		return strings.TrimSpace(message)
	}
	var value any
	if json.Unmarshal(raw, &value) != nil {
		return ""
	}
	return findOpenCodeV2ErrorMessage(value)
}

func findOpenCodeV2ErrorMessage(value any) string {
	switch typed := value.(type) {
	case string:
		return strings.TrimSpace(typed)
	case map[string]any:
		for _, key := range []string{"message", "error", "data", "cause"} {
			if nested, ok := typed[key]; ok {
				if message := findOpenCodeV2ErrorMessage(nested); message != "" {
					return message
				}
			}
		}
	}
	return ""
}

func (s *openCodeSession) applyOpenCodeV2ToolEvent(eventType string, payload openCodeV2EventPayload) {
	callID := firstNonEmpty(strings.TrimSpace(payload.ID), strings.TrimSpace(payload.CallID))
	messageID := strings.TrimSpace(payload.AssistantMessageID)
	if callID == "" || messageID == "" {
		return
	}
	s.mu.Lock()
	if s.v2ToolActivity == nil {
		s.v2ToolActivity = make(map[string]openCodeV2ToolActivity)
	}
	activity := s.v2ToolActivity[callID]
	activity.MessageID = messageID
	if name := strings.TrimSpace(payload.Name); name != "" {
		activity.Name = name
	}
	switch eventType {
	case "session.tool.input.started":
		activity.Status = "streaming"
		activity.Input = json.RawMessage(`{}`)
		activity.Title = ""
	case "session.tool.input.delta":
		s.v2ToolActivity[callID] = activity
		s.touchBusyLocked()
		s.mu.Unlock()
		return
	case "session.tool.input.ended":
		var input map[string]json.RawMessage
		if json.Unmarshal([]byte(payload.Text), &input) == nil && input != nil {
			activity.Input, _ = json.Marshal(input)
		}
	case "session.tool.called":
		activity.Status = "running"
		if len(payload.Input) > 0 && json.Valid(payload.Input) {
			activity.Input = append(json.RawMessage(nil), payload.Input...)
		}
	case "session.tool.progress":
		activity.Status = "running"
		if title := openCodeV2ToolMetadataTitle(payload.Metadata); title != "" {
			activity.Title = title
		}
	case "session.tool.success":
		activity.Status = "completed"
		if title := openCodeV2ToolMetadataTitle(payload.Metadata); title != "" {
			activity.Title = title
		}
	case "session.tool.failed":
		activity.Status = "error"
		if title := openCodeV2ToolErrorSummary(payload.Error); title != "" {
			activity.Title = title
		} else if title := openCodeV2ToolMetadataTitle(payload.Metadata); title != "" {
			activity.Title = title
		}
	}
	if activity.Status == "" {
		activity.Status = "streaming"
	}
	if len(activity.Input) == 0 || !json.Valid(activity.Input) {
		activity.Input = json.RawMessage(`{}`)
	}
	s.v2ToolActivity[callID] = activity
	s.touchBusyLocked()
	s.messageRole[messageID] = "assistant"
	part := openCodeV2LiveToolPart(s.sessionID, callID, activity, eventType == "session.tool.failed", payload.Content)
	s.applyPartLocked("assistant", part, true)
	s.mu.Unlock()
	s.notify()
}

func openCodeV2LiveToolPart(sessionID, callID string, activity openCodeV2ToolActivity, failed bool, content json.RawMessage) json.RawMessage {
	state := map[string]any{
		"status":  activity.Status,
		"input":   activity.Input,
		"title":   activity.Title,
		"output":  openCodeV2ToolContentText(content),
		"isError": failed,
	}
	part := map[string]any{
		"id":        callID,
		"sessionID": sessionID,
		"messageID": activity.MessageID,
		"type":      "tool",
		"tool":      activity.Name,
		"state":     state,
	}
	encoded, err := json.Marshal(part)
	if err != nil {
		return nil
	}
	return encoded
}

func openCodeV2ToolMetadataTitle(raw json.RawMessage) string {
	var metadata map[string]json.RawMessage
	if json.Unmarshal(raw, &metadata) != nil {
		return ""
	}
	for _, key := range []string{"title", "summary", "description"} {
		var value string
		if json.Unmarshal(metadata[key], &value) == nil && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func openCodeV2ToolErrorSummary(raw json.RawMessage) string {
	var errorInfo struct {
		Message string `json:"message"`
		Data    struct {
			Message string `json:"message"`
		} `json:"data"`
	}
	if json.Unmarshal(raw, &errorInfo) != nil {
		return ""
	}
	return firstNonEmpty(strings.TrimSpace(errorInfo.Message), strings.TrimSpace(errorInfo.Data.Message))
}

func openCodeV2ToolContentText(raw json.RawMessage) string {
	var content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &content) != nil {
		return ""
	}
	texts := make([]string, 0, len(content))
	for _, item := range content {
		if strings.EqualFold(strings.TrimSpace(item.Type), "text") && strings.TrimSpace(item.Text) != "" {
			texts = append(texts, strings.TrimSpace(item.Text))
		}
	}
	return strings.Join(texts, "\n")
}

func (s *openCodeSession) waitForExit(exited <-chan error) {
	if s.cmd == nil {
		s.closeExitCh()
		return
	}
	err := <-exited
	reapManagedBrowserAfterProviderExit(s.dataDir, s.managedBrowserSessionKey, s.cmd)
	s.closeExitCh()

	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.clearBusyLocked()
		s.pendingApproval = nil
		s.pendingToolInput = nil
		s.resolveBrowserHandoffLocked()
		if err != nil {
			s.lastError = err.Error()
			s.lastSystemNotice = "OpenCode server exited with error"
			s.status = "OpenCode server exited with error"
		} else {
			s.lastSystemNotice = "OpenCode server exited"
			s.status = "OpenCode server exited"
		}
	}
	s.mu.Unlock()
	s.notify()
}

func (s *openCodeSession) closeExitCh() {
	s.exitOnce.Do(func() {
		if strings.TrimSpace(s.openCodeConfigOverlay) != "" {
			_ = os.RemoveAll(s.openCodeConfigOverlay)
		}
		close(s.exitCh)
	})
}

func (s *openCodeSession) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *openCodeSession) markIdleLocked() bool {
	wasBusyExternal := s.busyExternal || strings.TrimSpace(s.status) == "OpenCode is active in another process"
	wasBusy := s.busy || s.activeTurnID != "" || strings.TrimSpace(s.status) == "OpenCode is working..."

	s.clearBusyLocked()
	s.setBrowserActivityIdleLocked()

	switch {
	case wasBusyExternal:
		s.status = "OpenCode session ready"
		s.lastSystemNotice = "OpenCode session ready"
	case wasBusy:
		s.status = "Turn completed"
		s.lastSystemNotice = "Turn completed"
	}
	return wasBusyExternal || wasBusy
}

func (s *openCodeSession) touchLocked() {
	s.lastActivityAt = time.Now()
}

func (s *openCodeSession) appendSystemNotice(message string) {
	if strings.TrimSpace(message) == "" {
		return
	}
	s.mu.Lock()
	s.touchLocked()
	s.appendEntryLocked("", TranscriptSystem, message)
	s.lastSystemNotice = message
	s.status = message
	s.mu.Unlock()
	s.notify()
}

func (s *openCodeSession) appendSystemError(err error) {
	if err == nil {
		return
	}
	message := strings.TrimSpace(err.Error())
	if message == "" {
		return
	}
	s.mu.Lock()
	s.touchLocked()
	s.appendEntryLocked("", TranscriptError, message)
	s.lastError = message
	s.lastSystemNotice = message
	s.status = "OpenCode error"
	s.mu.Unlock()
	s.notify()
}

func (s *openCodeSession) markEventStreamInterrupted(err error) {
	if err == nil {
		return
	}
	message := strings.TrimSpace(err.Error())
	if message == "" {
		return
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.touchLocked()
	s.lastError = message
	s.lastSystemNotice = openCodeStreamDisconnectMsg
	s.status = openCodeStreamDisconnectMsg
	s.mu.Unlock()

	s.notify()
}

func (s *openCodeSession) markEventStreamRecovered() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.lastError = ""
	s.lastSystemNotice = openCodeStreamRecoverMsg
	s.status = openCodeStreamRecoverMsg
	s.mu.Unlock()
	s.notify()
}

func (s *openCodeSession) appendEntryLocked(itemID string, kind TranscriptKind, text string) {
	if itemID != "" {
		if index, ok := s.entryIndex[itemID]; ok {
			s.invalidateTranscriptCacheLocked()
			s.entries[index].Text += text
			return
		}
		s.entryIndex[itemID] = len(s.entries)
	}
	s.invalidateTranscriptCacheLocked()
	if kind == TranscriptUser {
		s.controlInput.observeInput()
	}
	s.entries = append(s.entries, transcriptEntry{ItemID: itemID, Kind: kind, Text: text})
}

func (s *openCodeSession) upsertItemEntryLocked(itemID string, kind TranscriptKind, text string) {
	if itemID == "" {
		s.appendEntryLocked("", kind, text)
		return
	}
	if index, ok := s.entryIndex[itemID]; ok {
		if s.entries[index].Kind == kind && s.entries[index].Text == text {
			return
		}
		s.invalidateTranscriptCacheLocked()
		s.entries[index].Kind = kind
		s.entries[index].Text = text
		return
	}
	s.entryIndex[itemID] = len(s.entries)
	s.invalidateTranscriptCacheLocked()
	if kind == TranscriptUser {
		s.controlInput.observeInput()
	}
	s.entries = append(s.entries, transcriptEntry{ItemID: itemID, Kind: kind, Text: text})
}

func (s *openCodeSession) appendDeltaToItemLocked(itemID string, kind TranscriptKind, text string) {
	if text == "" {
		return
	}
	if itemID == "" {
		s.appendEntryLocked("", kind, text)
		return
	}
	if index, ok := s.entryIndex[itemID]; ok {
		s.invalidateTranscriptCacheLocked()
		if s.entries[index].Kind == "" || s.entries[index].Kind == TranscriptOther {
			s.entries[index].Kind = kind
		}
		s.entries[index].Text += text
		return
	}
	s.entryIndex[itemID] = len(s.entries)
	s.invalidateTranscriptCacheLocked()
	if kind == TranscriptUser {
		s.controlInput.observeInput()
	}
	s.entries = append(s.entries, transcriptEntry{ItemID: itemID, Kind: kind, Text: text})
}

func (s *openCodeSession) mergeHistoryItemLocked(itemID string, kind TranscriptKind, text string) {
	if strings.TrimSpace(text) == "" {
		return
	}
	if itemID == "" {
		s.appendEntryLocked("", kind, text)
		return
	}
	if index, ok := s.entryIndex[itemID]; ok {
		changed := s.entries[index].Kind != kind
		current := s.entries[index].Text
		s.entries[index].Kind = kind
		switch {
		case current == "":
			s.entries[index].Text = text
			changed = true
		case strings.HasPrefix(text, current):
			s.entries[index].Text = text
			changed = true
		case strings.HasPrefix(current, text):
			return
		default:
			s.entries[index].Text = text
			changed = true
		}
		if changed {
			s.invalidateTranscriptCacheLocked()
		}
		return
	}
	s.entryIndex[itemID] = len(s.entries)
	s.invalidateTranscriptCacheLocked()
	if kind == TranscriptUser {
		s.controlInput.observeInput()
	}
	s.entries = append(s.entries, transcriptEntry{ItemID: itemID, Kind: kind, Text: text})
}

func (s *openCodeSession) getJSON(parent context.Context, path string, out any) error {
	ctx, cancel := context.WithTimeout(parent, openCodeRPCTimeout)
	defer cancel()

	requestPath := s.apiPath(path)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL+requestPath, nil)
	if err != nil {
		return err
	}
	s.authorize(req)
	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return fmt.Errorf("GET %s: %s: %s", requestPath, resp.Status, strings.TrimSpace(string(body)))
	}
	if out == nil {
		return nil
	}
	if s.apiV2 {
		var envelope json.RawMessage
		if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
			return err
		}
		var wrapped struct {
			Data json.RawMessage `json:"data"`
		}
		if json.Unmarshal(envelope, &wrapped) == nil && len(wrapped.Data) > 0 {
			envelope = wrapped.Data
		}
		return json.Unmarshal(envelope, out)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (s *openCodeSession) postJSON(parent context.Context, path string, payload any, out any) error {
	ctx, cancel := context.WithTimeout(parent, openCodeRPCTimeout)
	defer cancel()

	var err error
	raw := []byte("{}")
	if payload != nil {
		raw, err = json.Marshal(payload)
		if err != nil {
			return err
		}
	}
	requestPath := s.apiPath(path)
	if s.apiV2 && path == "/session" {
		requestPath = "/api/session"
		if payload == nil {
			raw, err = json.Marshal(openCodeV2SessionCreate{Location: openCodeLocation{Directory: s.projectPath}})
			if err != nil {
				return err
			}
		}
	} else if s.apiV2 && strings.HasSuffix(path, "/abort") {
		requestPath = "/api" + strings.TrimSuffix(path, "/abort") + "/interrupt"
	} else if s.apiV2 && strings.HasPrefix(path, "/permission/") && strings.HasSuffix(path, "/reply") {
		requestPath = "/api/session/" + url.PathEscape(s.sessionID) + path
		var reply openCodePermissionReply
		if err := json.Unmarshal(raw, &reply); err == nil {
			raw, err = json.Marshal(struct {
				Decision string `json:"decision"`
			}{Decision: reply.Reply})
			if err != nil {
				return err
			}
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.baseURL+requestPath, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("content-type", "application/json")
	s.authorize(req)
	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return fmt.Errorf("POST %s: %s: %s", requestPath, resp.Status, strings.TrimSpace(string(data)))
	}
	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	if s.apiV2 {
		var envelope json.RawMessage
		if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
			return err
		}
		var wrapped struct {
			Data json.RawMessage `json:"data"`
		}
		if json.Unmarshal(envelope, &wrapped) == nil && len(wrapped.Data) > 0 {
			envelope = wrapped.Data
		}
		return json.Unmarshal(envelope, out)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (s *openCodeSession) apiPath(path string) string {
	if !s.apiV2 {
		return path
	}
	switch path {
	case "/session/status":
		return "/api/session/active"
	case "/permission":
		return "/api/session/" + url.PathEscape(strings.TrimSpace(s.sessionID)) + "/permission"
	case "/question":
		return "/api/session/" + url.PathEscape(strings.TrimSpace(s.sessionID)) + "/form"
	default:
		return "/api" + path
	}
}

func (s *openCodeSession) authorize(req *http.Request) {
	if password := strings.TrimSpace(s.password); password != "" {
		req.SetBasicAuth("opencode", password)
	}
}

func (s *openCodeSession) detectOpenCodeAPIVersion(parent context.Context, v2Hint bool) error {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	probe := func(path string) (int, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL+path, nil)
		if err != nil {
			return 0, err
		}
		s.authorize(req)
		resp, err := s.http.Do(req)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		return resp.StatusCode, nil
	}
	for _, path := range []string{"/api/info", "/api/session?limit=1"} {
		status, err := probe(path)
		if err == nil && status >= 200 && status < 300 {
			s.apiV2 = true
			return nil
		}
	}
	if v2Hint {
		return fmt.Errorf("OpenCode v2 server started, but its API could not be reached")
	}
	for _, path := range []string{"/session?limit=1", "/agent"} {
		status, err := probe(path)
		if err == nil && status >= 200 && status < 300 {
			s.apiV2 = false
			return nil
		}
	}
	// Older v1 builds do not expose an info route. Keep the readiness-line
	// version as the last resort for these builds after checking their root API.
	s.apiV2 = false
	return nil
}

type openCodeLocation struct {
	Directory string `json:"directory"`
}

type openCodeV2SessionCreate struct {
	Location openCodeLocation `json:"location"`
}

type openCodePermissionOverride struct {
	Edit              string `json:"edit,omitempty"`
	Bash              string `json:"bash,omitempty"`
	WebFetch          string `json:"webfetch,omitempty"`
	DoomLoop          string `json:"doom_loop,omitempty"`
	ExternalDirectory string `json:"external_directory,omitempty"`
}

type openCodeConfigOverride struct {
	Permission openCodePermissionOverride `json:"permission,omitempty"`
	MCP        map[string]json.RawMessage `json:"mcp,omitempty"`
}

func openCodePermissionOverrideForPreset(preset codexcli.Preset) openCodePermissionOverride {
	switch preset {
	case codexcli.PresetSafe:
		// OpenCode does not expose Codex's read-only sandbox directly, so the
		// closest safe preset is "ask before everything that mutates or escapes".
		return openCodePermissionOverride{
			Edit:              "ask",
			Bash:              "ask",
			WebFetch:          "ask",
			DoomLoop:          "ask",
			ExternalDirectory: "ask",
		}
	case codexcli.PresetFullAuto:
		// Match workspace-write-like behavior by allowing in-project work while
		// still prompting before broader filesystem escapes or loop-risk cases.
		return openCodePermissionOverride{
			Edit:              "allow",
			Bash:              "allow",
			WebFetch:          "allow",
			DoomLoop:          "ask",
			ExternalDirectory: "ask",
		}
	default:
		return openCodePermissionOverride{
			Edit:              "allow",
			Bash:              "allow",
			WebFetch:          "allow",
			DoomLoop:          "allow",
			ExternalDirectory: "allow",
		}
	}
}

func openCodeConfigContentForPreset(preset codexcli.Preset) (string, error) {
	raw, err := json.Marshal(openCodeConfigOverride{
		Permission: openCodePermissionOverrideForPreset(preset),
	})
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func openCodeConfigContentForLaunch(req LaunchRequest) (string, error) {
	override := openCodeConfigOverride{
		Permission: openCodePermissionOverrideForPreset(req.Preset),
	}
	if raw, ok, err := openCodePlaywrightMCPOverride(req); err != nil {
		return "", err
	} else if ok {
		override.MCP = map[string]json.RawMessage{
			"playwright": raw,
		}
	}
	if raw, ok, err := openCodeRuntimeMCPOverride(req); err != nil {
		return "", err
	} else if ok {
		if override.MCP == nil {
			override.MCP = map[string]json.RawMessage{}
		}
		override.MCP["lcr_runtime"] = raw
	}
	encoded, err := json.Marshal(override)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func envWithOverride(base []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(base)+1)
	for _, e := range base {
		if strings.HasPrefix(e, prefix) {
			continue
		}
		out = append(out, e)
	}
	out = append(out, key+"="+value)
	return out
}

func buildOpenCodeServerCommand(projectPath string, preset codexcli.Preset) (*exec.Cmd, error) {
	return buildOpenCodeServerCommandForLaunch(LaunchRequest{
		Provider:    ProviderOpenCode,
		ProjectPath: projectPath,
		Preset:      preset,
	}, "")
}

func buildOpenCodeServerCommandForLaunch(req LaunchRequest, xdgConfigHome string) (*exec.Cmd, error) {
	cmd := exec.Command("opencode", "serve", "--hostname", "127.0.0.1", "--port", "0", "--print-logs")
	cmd.Dir = req.ProjectPath
	configContent, err := openCodeConfigContentForLaunch(req)
	if err != nil {
		return nil, err
	}
	cmd.Env = envWithOverride(os.Environ(), "OPENCODE_CONFIG_CONTENT", configContent)
	if trimmed := strings.TrimSpace(xdgConfigHome); trimmed != "" {
		cmd.Env = withEnvOverride(cmd.Env, "XDG_CONFIG_HOME", trimmed)
	}
	if trimmed := strings.TrimSpace(req.OpenCodeDataHome); trimmed != "" {
		cmd.Env = withEnvOverride(cmd.Env, "XDG_DATA_HOME", trimmed)
	}
	return cmd, nil
}

func buildOpenCodeServerCommandWithPolicy(projectPath string, preset codexcli.Preset, policy browserctl.Policy) (*exec.Cmd, error) {
	req := LaunchRequest{
		Provider:         ProviderOpenCode,
		ProjectPath:      projectPath,
		Preset:           preset,
		PlaywrightPolicy: policy,
	}
	ensureManagedPlaywrightSessionKey(&req)
	cmd, err := buildOpenCodeServerCommandForLaunch(req, "")
	if err != nil {
		return nil, err
	}
	cmd.Env = browserctl.AppendEnv(cmd.Env, string(ProviderOpenCode), policy)
	return cmd, nil
}

func startOpenCodeServer(req LaunchRequest, xdgConfigHome string) (string, string, bool, *exec.Cmd, <-chan error, error) {
	cmd, err := buildOpenCodeServerCommandForLaunch(req, xdgConfigHome)
	if err != nil {
		return "", "", false, nil, nil, err
	}
	cmd.Env = browserctl.AppendEnv(cmd.Env, string(ProviderOpenCode), req.PlaywrightPolicy)
	baseURL, password, v2, exited, err := startOpenCodeServerCommandWithAuth(cmd, openCodeRPCTimeout)
	if err != nil {
		return "", "", false, nil, nil, err
	}
	return baseURL, password, v2, cmd, exited, nil
}

// startOpenCodeServerCommand accepts a command and timeout so startup can be
// tested without installing OpenCode. exited has the sole cmd.Wait result.
func startOpenCodeServerCommand(cmd *exec.Cmd, timeout time.Duration) (string, <-chan error, error) {
	baseURL, _, _, exited, err := startOpenCodeServerCommandWithAuth(cmd, timeout)
	return baseURL, exited, err
}

func startOpenCodeServerCommandWithAuth(cmd *exec.Cmd, timeout time.Duration) (string, string, bool, <-chan error, error) {
	password, err := ensureOpenCodeServerPassword(cmd)
	if err != nil {
		return "", "", false, nil, err
	}
	stdout, stderr, err := startWithOwnedOutputPipes(cmd)
	if err != nil {
		return "", "", false, nil, err
	}

	var stderrMu sync.Mutex
	var stderrTail bytes.Buffer
	withStderr := func(err error) error {
		stderrMu.Lock()
		detail := strings.TrimSpace(stderrTail.String())
		stderrMu.Unlock()
		if detail == "" {
			return err
		}
		return fmt.Errorf("%w (%s)", err, detail)
	}
	type readyInfo struct {
		url string
		v2  bool
	}
	ready := make(chan readyInfo, 1)
	streamErr := make(chan error, 2)
	var once sync.Once
	handle := func(r *os.File) {
		scanner := bufio.NewScanner(r)
		const maxTokenSize = 1024 * 1024
		buf := make([]byte, 0, 64*1024)
		scanner.Buffer(buf, maxTokenSize)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if url, v2, ok := openCodeReadyLine(line); ok {
				once.Do(func() { ready <- readyInfo{url: url, v2: v2} })
				continue
			}
			if parsedPassword, ok := openCodePasswordLine(line); ok {
				stderrMu.Lock()
				if password == "" {
					password = parsedPassword
				}
				stderrMu.Unlock()
				continue
			}
			if line == "" {
				continue
			}
			// Keep non-readiness output from both streams, using the same
			// mutex-guarded diagnostic buffer pattern as threadAdminClient.
			stderrMu.Lock()
			if stderrTail.Len() > 0 {
				stderrTail.WriteByte('\n')
			}
			if len(line) > threadAdminStderrLimit {
				line = line[len(line)-threadAdminStderrLimit:]
			}
			if excess := stderrTail.Len() + len(line) - threadAdminStderrLimit; excess > 0 {
				stderrTail.Next(excess)
			}
			stderrTail.WriteString(line)
			stderrMu.Unlock()
		}
		if err := scanner.Err(); err != nil {
			streamErr <- err
		}
	}
	var captured sync.WaitGroup
	captureProcessOutput(&captured, stdout, handle)
	captureProcessOutput(&captured, stderr, handle)
	exited := make(chan error, 1)
	go func() {
		err := cmd.Wait()
		// Wait cannot close our pipes. Drain the final diagnosis before
		// publishing exit, but do not wait forever on inherited child pipes.
		waitForOutputDrain(&captured, appServerOutputDrainTimeout)
		closeFiles(stdout, stderr)
		captured.Wait()
		exited <- err
	}()
	fail := func(err error) (string, string, bool, <-chan error, error) {
		_ = cmd.Process.Kill()
		<-exited
		return "", "", false, nil, withStderr(err)
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case info := <-ready:
		stderrMu.Lock()
		readyPassword := password
		stderrMu.Unlock()
		return strings.TrimRight(info.url, "/"), readyPassword, info.v2, exited, nil
	case err := <-streamErr:
		return fail(err)
	case err := <-exited:
		if err == nil {
			err = io.EOF
		}
		return "", "", false, nil, withStderr(fmt.Errorf("opencode server exited before startup: %w", err))
	case <-timer.C:
		return fail(fmt.Errorf("timed out waiting for opencode server to start"))
	}
}

func ensureOpenCodeServerPassword(cmd *exec.Cmd) (string, error) {
	if cmd == nil {
		return "", errors.New("opencode server command is nil")
	}
	password := openCodeServerPasswordFromEnv(cmd.Env)
	if password == "" {
		var secret [32]byte
		if _, err := rand.Read(secret[:]); err != nil {
			return "", fmt.Errorf("generate opencode server password: %w", err)
		}
		password = hex.EncodeToString(secret[:])
	}
	// Set the legacy variable explicitly. OpenCode v1 reads it, and v2.2.3
	// continues to accept it alongside OPENCODE_PASSWORD. Doing this before
	// launch means readiness never depends on winning a race with the server's
	// later "server password" output line.
	env := cmd.Env
	if env == nil {
		env = os.Environ()
	}
	cmd.Env = withEnvOverride(env, "OPENCODE_SERVER_PASSWORD", password)
	return password, nil
}

func openCodeReadyLine(line string) (string, bool, bool) {
	if strings.HasPrefix(line, openCodeListeningPrefix) {
		return strings.TrimSpace(strings.TrimPrefix(line, openCodeListeningPrefix)), false, true
	}
	const v2Prefix = "server listening on "
	if strings.HasPrefix(line, v2Prefix) {
		return strings.TrimSpace(strings.TrimPrefix(line, v2Prefix)), true, true
	}
	return "", false, false
}

func openCodePasswordLine(line string) (string, bool) {
	const prefix = "server password"
	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(line)), prefix) {
		return "", false
	}
	value := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), prefix))
	value = strings.TrimSpace(strings.TrimPrefix(value, ":"))
	if value == "" {
		return "", false
	}
	return value, true
}

func openCodeServerPasswordFromEnv(env []string) string {
	if env == nil {
		env = os.Environ()
	}
	for _, key := range []string{"OPENCODE_PASSWORD", "OPENCODE_SERVER_PASSWORD"} {
		prefix := key + "="
		for _, entry := range env {
			if strings.HasPrefix(entry, prefix) {
				if value := strings.TrimSpace(strings.TrimPrefix(entry, prefix)); value != "" {
					return value
				}
			}
		}
	}
	return ""
}

func buildOpenCodePromptRequest(input Submission, agent, model, reasoning string) (openCodePromptRequest, error) {
	parts := make([]openCodePromptPart, 0, 1+len(input.Attachments))
	if text := strings.TrimSpace(input.Text); text != "" {
		parts = append(parts, openCodePromptPart{
			Type: "text",
			Text: text,
		})
	}
	for _, attachment := range input.Attachments {
		if attachment.Kind != AttachmentLocalImage {
			continue
		}
		filePart, err := openCodeFilePart(attachment.Path)
		if err != nil {
			return openCodePromptRequest{}, err
		}
		parts = append(parts, filePart)
	}
	req := openCodePromptRequest{
		Agent: strings.TrimSpace(agent),
		Parts: parts,
	}
	if providerID, modelID := splitOpenCodeModelKey(model); providerID != "" && modelID != "" {
		req.Model = &openCodePromptModel{
			ProviderID: providerID,
			ModelID:    modelID,
		}
	}
	if reasoning = strings.TrimSpace(reasoning); reasoning != "" {
		req.Variant = reasoning
	}
	return req, nil
}

func buildOpenCodeV2PromptRequest(input Submission) (openCodeV2PromptRequest, error) {
	request := openCodeV2PromptRequest{Text: strings.TrimSpace(input.Text)}
	for _, attachment := range input.Attachments {
		if attachment.Kind != AttachmentLocalImage {
			continue
		}
		file, err := openCodeFilePart(attachment.Path)
		if err != nil {
			return openCodeV2PromptRequest{}, err
		}
		request.Files = append(request.Files, file)
	}
	return request, nil
}

type openCodeV2PromptRequest struct {
	Text  string               `json:"text,omitempty"`
	Files []openCodePromptPart `json:"files,omitempty"`
}

type openCodeV2ModelSelection struct {
	ID         string `json:"id"`
	ProviderID string `json:"providerID"`
	Variant    string `json:"variant,omitempty"`
}

type openCodeV2ModelRequest struct {
	Model openCodeV2ModelSelection `json:"model"`
}

type openCodeV2AgentRequest struct {
	Agent string `json:"agent"`
}

func openCodeFilePart(path string) (openCodePromptPart, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return openCodePromptPart{}, err
	}
	mimeType := mime.TypeByExtension(strings.ToLower(filepath.Ext(path)))
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	return openCodePromptPart{
		Type:     "file",
		Mime:     mimeType,
		Filename: filepath.Base(path),
		URL:      "data:" + mimeType + ";base64," + base64.StdEncoding.EncodeToString(data),
	}, nil
}

func renderOpenCodePart(role string, raw json.RawMessage) (TranscriptKind, string) {
	var header struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &header); err != nil {
		return TranscriptOther, ""
	}
	switch strings.TrimSpace(header.Type) {
	case "text":
		var payload struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			return TranscriptOther, ""
		}
		text := strings.TrimSpace(payload.Text)
		if text == "" {
			return TranscriptOther, ""
		}
		if strings.EqualFold(strings.TrimSpace(role), "user") {
			return TranscriptUser, text
		}
		return TranscriptAgent, text
	case "reasoning":
		var payload struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			return TranscriptOther, ""
		}
		text := strings.TrimSpace(payload.Text)
		if text == "" {
			return TranscriptOther, ""
		}
		return TranscriptReasoning, text
	case "tool":
		var payload struct {
			Tool  string `json:"tool"`
			State struct {
				Status string `json:"status"`
				Title  string `json:"title"`
				Input  struct {
					Command     string `json:"command"`
					Description string `json:"description"`
				} `json:"input"`
			} `json:"state"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			return TranscriptOther, ""
		}
		toolName := strings.TrimSpace(payload.Tool)
		status := strings.TrimSpace(payload.State.Status)
		summary := summarizeOpenCodeToolDetail(
			toolName,
			payload.State.Input.Description,
			payload.State.Title,
			payload.State.Input.Command,
		)
		switch {
		case toolName != "" && status != "" && summary != "":
			return TranscriptTool, fmt.Sprintf("Tool %s %s: %s", toolName, status, summary)
		case toolName != "" && summary != "":
			return TranscriptTool, fmt.Sprintf("Tool %s: %s", toolName, summary)
		case summary != "":
			return TranscriptTool, "Tool: " + summary
		case toolName != "" && status != "":
			return TranscriptTool, fmt.Sprintf("Tool %s %s", toolName, status)
		case toolName != "":
			return TranscriptTool, "Tool " + toolName
		default:
			return TranscriptTool, "Tool activity"
		}
	case "patch":
		var payload struct {
			Files []string `json:"files"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			return TranscriptOther, ""
		}
		files := summarizeOpenCodePaths(payload.Files, 3)
		if len(files) == 0 {
			return TranscriptFileChange, "Patch applied"
		}
		return TranscriptFileChange, "Patch touched " + strings.Join(files, ", ")
	case "file":
		var payload struct {
			Mime     string `json:"mime"`
			Filename string `json:"filename"`
			Source   struct {
				Path string `json:"path"`
			} `json:"source"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			return TranscriptOther, ""
		}
		name := strings.TrimSpace(payload.Filename)
		if name == "" {
			name = strings.TrimSpace(filepath.Base(payload.Source.Path))
		}
		switch {
		case name != "" && strings.TrimSpace(payload.Mime) != "":
			return TranscriptUser, fmt.Sprintf("[attached file] %s (%s)", name, strings.TrimSpace(payload.Mime))
		case name != "":
			return TranscriptUser, "[attached file] " + name
		default:
			return TranscriptUser, "[attached file]"
		}
	case "compaction":
		return TranscriptSystem, "Conversation history compacted"
	default:
		return TranscriptOther, ""
	}
}

func summarizeOpenCodeToolDetail(toolName string, values ...string) string {
	for _, value := range values {
		text := strings.TrimSpace(value)
		if text == "" {
			continue
		}
		if looksLikeOpenCodePathSummary(text) && toolName != "bash" {
			text = strings.TrimSpace(filepath.Base(text))
		}
		if text != "" {
			return text
		}
	}
	return ""
}

func looksLikeOpenCodePathSummary(text string) bool {
	if text == "" || strings.Contains(text, " ") {
		return false
	}
	return strings.ContainsAny(text, `/\`)
}

func summarizeOpenCodePaths(paths []string, limit int) []string {
	if limit <= 0 {
		limit = len(paths)
	}
	out := make([]string, 0, min(len(paths), limit))
	seen := map[string]struct{}{}
	for _, path := range paths {
		label := strings.TrimSpace(filepath.Base(strings.TrimSpace(path)))
		if label == "" {
			label = strings.TrimSpace(path)
		}
		if label == "" {
			continue
		}
		if _, ok := seen[label]; ok {
			continue
		}
		seen[label] = struct{}{}
		out = append(out, label)
		if len(out) >= limit {
			break
		}
	}
	return out
}

func renderOpenCodeMessageError(info openCodeMessageInfo) (string, string) {
	if info.Error == nil {
		return "", ""
	}
	code := info.Error.Data.StatusCode
	message := strings.TrimSpace(info.Error.Data.Message)
	url := strings.TrimSpace(info.Error.Data.Metadata.URL)
	provider := openCodeProviderLabel(info.ProviderID)

	switch {
	case code == 403 && strings.EqualFold(strings.TrimSpace(info.ProviderID), "openai") && strings.Contains(strings.ToLower(url), "api.openai.com/v1/responses"):
		summary := "OpenCode OpenAI request rejected (HTTP 403)"
		detail := "OpenCode OpenAI request was rejected with HTTP 403 Forbidden by https://api.openai.com/v1/responses. Check `opencode auth list`, refresh OpenCode OpenAI auth or API key if needed, then use `/reconnect` in Little Control Room."
		return summary, detail
	case code > 0:
		summary := fmt.Sprintf("OpenCode %s request failed (HTTP %d)", provider, code)
		detail := summary
		if message != "" {
			detail += ": " + message
		}
		if url != "" {
			detail += " (" + url + ")"
		}
		return summary, detail
	case message != "":
		summary := "OpenCode " + provider + " error"
		return summary, summary + ": " + message
	default:
		name := strings.TrimSpace(info.Error.Name)
		if name == "" {
			name = "error"
		}
		summary := "OpenCode " + provider + " error"
		return summary, summary + ": " + name
	}
}

func openCodeProviderLabel(providerID string) string {
	switch strings.ToLower(strings.TrimSpace(providerID)) {
	case "openai":
		return "OpenAI"
	case "":
		return "provider"
	default:
		return strings.TrimSpace(providerID)
	}
}

func qualifiedOpenCodeModelKey(providerID, modelID string) string {
	providerID = strings.TrimSpace(providerID)
	modelID = strings.TrimSpace(modelID)
	if providerID == "" {
		return modelID
	}
	if modelID == "" {
		return providerID
	}
	return providerID + "/" + modelID
}

func splitOpenCodeModelKey(value string) (string, string) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", ""
	}
	if providerID, modelID, ok := strings.Cut(value, "/"); ok {
		return strings.TrimSpace(providerID), strings.TrimSpace(modelID)
	}
	return "", value
}

func openCodeReasoningOptions(model openCodeProviderModel) []ReasoningEffortOption {
	type variantSpec struct {
		ID              string         `json:"id"`
		Name            string         `json:"name"`
		ReasoningEffort string         `json:"reasoningEffort"`
		Options         map[string]any `json:"options"`
	}
	variants := make(map[string]variantSpec)
	if len(model.Variants) > 0 {
		if json.Unmarshal(model.Variants, &variants) != nil {
			var list []variantSpec
			if json.Unmarshal(model.Variants, &list) == nil {
				for index, variant := range list {
					id := firstNonEmpty(strings.TrimSpace(variant.ID), strings.TrimSpace(variant.Name))
					if id == "" {
						id = fmt.Sprintf("variant_%d", index+1)
					}
					variants[id] = variant
				}
			}
		}
	}
	options := make([]ReasoningEffortOption, 0, len(variants))
	seen := map[string]struct{}{}
	for variantID, variant := range variants {
		effort := strings.TrimSpace(variant.ReasoningEffort)
		if effort == "" {
			if raw, ok := variant.Options["reasoningEffort"].(string); ok {
				effort = strings.TrimSpace(raw)
			}
		}
		if effort == "" {
			effort = strings.TrimSpace(variantID)
		}
		if effort == "" {
			continue
		}
		if _, ok := seen[effort]; ok {
			continue
		}
		seen[effort] = struct{}{}
		description := firstNonEmpty(strings.TrimSpace(variant.Name), strings.TrimSpace(variantID))
		if description == effort {
			description = ""
		}
		options = append(options, ReasoningEffortOption{
			ReasoningEffort: effort,
			Description:     description,
		})
	}
	sort.SliceStable(options, func(i, j int) bool {
		return openCodeReasoningRank(options[i].ReasoningEffort) < openCodeReasoningRank(options[j].ReasoningEffort)
	})
	return options
}

func openCodeDefaultReasoningEffort(model openCodeProviderModel) string {
	if raw, ok := model.Options["reasoningEffort"].(string); ok && strings.TrimSpace(raw) != "" {
		return strings.TrimSpace(raw)
	}
	options := openCodeReasoningOptions(model)
	if len(options) == 0 {
		return ""
	}
	return options[0].ReasoningEffort
}

func openCodeReasoningRank(value string) int {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "none":
		return 0
	case "low":
		return 1
	case "medium":
		return 2
	case "high":
		return 3
	case "xhigh":
		return 4
	case "max":
		return 5
	case "ultra":
		return 6
	default:
		return 100
	}
}

func normalizeAnswerValues(values []string) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			out = append(out, value)
		}
	}
	return out
}

func mapOpenCodePermission(request openCodePermissionRequest) *ApprovalRequest {
	kind := ApprovalCommandExecution
	grantRoot := ""
	if permission := strings.ToLower(strings.TrimSpace(request.Permission)); permission == "edit" || permission == "external_directory" {
		kind = ApprovalFileChange
		if len(request.Patterns) > 0 {
			grantRoot = strings.TrimSpace(request.Patterns[0])
		}
	}
	command := ""
	if raw, ok := request.Metadata["command"].(string); ok {
		command = strings.TrimSpace(raw)
	}
	reason := strings.TrimSpace(request.Permission)
	if len(request.Patterns) > 0 {
		reason = strings.TrimSpace(reason + " " + strings.Join(request.Patterns, ", "))
	}
	return &ApprovalRequest{
		ID:        strings.TrimSpace(request.ID),
		Kind:      kind,
		ThreadID:  strings.TrimSpace(request.SessionID),
		Command:   command,
		Reason:    reason,
		GrantRoot: grantRoot,
	}
}

func mapOpenCodeQuestion(request openCodeQuestionRequest) *ToolInputRequest {
	out := &ToolInputRequest{
		ID:       strings.TrimSpace(request.ID),
		ThreadID: strings.TrimSpace(request.SessionID),
	}
	for index, question := range request.Questions {
		item := ToolInputQuestion{
			Header:   strings.TrimSpace(question.Header),
			ID:       fmt.Sprintf("question_%d", index+1),
			Question: strings.TrimSpace(question.Question),
			IsOther:  question.Custom,
		}
		for _, option := range question.Options {
			item.Options = append(item.Options, ToolInputOption{
				Label:       strings.TrimSpace(option.Label),
				Description: strings.TrimSpace(option.Description),
			})
		}
		out.Questions = append(out.Questions, item)
	}
	return out
}

func mapOpenCodeV2Form(form openCodeV2Form) *ToolInputRequest {
	if strings.TrimSpace(form.ID) == "" {
		return nil
	}
	out := &ToolInputRequest{ID: strings.TrimSpace(form.ID), ThreadID: strings.TrimSpace(form.SessionID)}
	for index, question := range form.Questions {
		id := strings.TrimSpace(question.ID)
		if id == "" {
			id = fmt.Sprintf("question_%d", index+1)
		}
		item := ToolInputQuestion{
			Header:      firstNonEmpty(strings.TrimSpace(question.Header), strings.TrimSpace(question.Title)),
			ID:          id,
			Question:    firstNonEmpty(strings.TrimSpace(question.Question), strings.TrimSpace(question.Prompt), strings.TrimSpace(question.Title)),
			IsOther:     question.Custom,
			MultiSelect: question.Multiple,
		}
		for _, option := range question.Options {
			item.Options = append(item.Options, ToolInputOption{Label: strings.TrimSpace(option.Label), Description: strings.TrimSpace(option.Description)})
		}
		out.Questions = append(out.Questions, item)
	}
	if len(out.Questions) == 0 {
		return nil
	}
	return out
}

func buildOpenCodeStatusText(sessionID, projectPath, currentCWD, model, modelProvider, reasoningEffort, agent string, tokenUsage *threadTokenUsage) string {
	lines := []string{"Embedded OpenCode status"}
	if sessionID != "" {
		lines = append(lines, "thread: "+sessionID)
	}
	if projectPath != "" {
		lines = append(lines, "project: "+projectPath)
	}
	if currentCWD != "" {
		lines = append(lines, "cwd: "+currentCWD)
	}
	if model != "" {
		lines = append(lines, "model: "+model)
	}
	if modelProvider != "" {
		lines = append(lines, "model provider: "+modelProvider)
	}
	if reasoningEffort != "" {
		lines = append(lines, "reasoning effort: "+reasoningEffort)
	}
	if agent != "" {
		lines = append(lines, "agent: "+agent)
	}
	if tokenUsage != nil {
		if tokenUsage.Total.TotalTokens > 0 {
			lines = append(lines, fmt.Sprintf("total tokens: %d", tokenUsage.Total.TotalTokens))
		}
		if tokenUsage.Last.TotalTokens > 0 {
			lines = append(lines, fmt.Sprintf("last turn tokens: %d", tokenUsage.Last.TotalTokens))
		}
	}
	return strings.Join(lines, "\n")
}

func formatTranscriptEntryForProvider(provider Provider, kind TranscriptKind, text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}
	switch kind {
	case TranscriptUser:
		return "You: " + text
	case TranscriptAgent:
		return provider.Label() + ": " + text
	case TranscriptStatus:
		return "[status] " + text
	case TranscriptSystem:
		return "[system] " + text
	case TranscriptError:
		return "[error] " + text
	case TranscriptPlan:
		return formatPlanTranscriptEntry(text)
	case TranscriptReasoning:
		return "Reasoning: " + text
	default:
		return text
	}
}
