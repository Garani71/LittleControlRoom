package codexapp

import (
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPrepareOpenCodeConfigOverlayShadowsPlaywrightSkillAndSymlinksRest(t *testing.T) {
	sourceRoot := filepath.Join(t.TempDir(), "opencode")
	sourceSkillsDir := filepath.Join(sourceRoot, "skills")
	if err := os.MkdirAll(filepath.Join(sourceSkillsDir, "playwright"), 0o755); err != nil {
		t.Fatalf("mkdir playwright skill: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(sourceSkillsDir, "other"), 0o755); err != nil {
		t.Fatalf("mkdir other skill: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(sourceSkillsDir, "runtime"), 0o755); err != nil {
		t.Fatalf("mkdir runtime skill: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sourceSkillsDir, "playwright", "SKILL.md"), []byte("original playwright skill"), 0o644); err != nil {
		t.Fatalf("write original playwright skill: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sourceSkillsDir, "runtime", "SKILL.md"), []byte("original runtime skill"), 0o644); err != nil {
		t.Fatalf("write original runtime skill: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sourceSkillsDir, "other", "SKILL.md"), []byte("other skill"), 0o644); err != nil {
		t.Fatalf("write other skill: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sourceRoot, "config.json"), []byte(`{"demo":true}`), 0o644); err != nil {
		t.Fatalf("write config.json: %v", err)
	}

	overlayRoot, err := prepareOpenCodeConfigOverlay(t.TempDir(), sourceRoot)
	if err != nil {
		t.Fatalf("prepareOpenCodeConfigOverlay() error = %v", err)
	}

	configPath := filepath.Join(overlayRoot, "opencode", "config.json")
	if target, err := os.Readlink(configPath); err != nil {
		t.Fatalf("readlink config.json: %v", err)
	} else if target != filepath.Join(sourceRoot, "config.json") {
		t.Fatalf("config.json symlink = %q, want %q", target, filepath.Join(sourceRoot, "config.json"))
	}

	otherSkillPath := filepath.Join(overlayRoot, "opencode", "skills", "other")
	if target, err := os.Readlink(otherSkillPath); err != nil {
		t.Fatalf("readlink other skill: %v", err)
	} else if target != filepath.Join(sourceRoot, "skills", "other") {
		t.Fatalf("other skill symlink = %q, want %q", target, filepath.Join(sourceRoot, "skills", "other"))
	}

	playwrightSkillPath := filepath.Join(overlayRoot, "opencode", "skills", "playwright", "SKILL.md")
	raw, err := os.ReadFile(playwrightSkillPath)
	if err != nil {
		t.Fatalf("read overlay playwright skill: %v", err)
	}
	text := string(raw)
	if !strings.Contains(text, "Use the embedded Playwright MCP tools already wired through Little Control Room") {
		t.Fatalf("overlay Playwright skill text missing managed browser guidance: %s", text)
	}
	if !strings.Contains(text, "lcr_runtime/request_browser_attention") || !strings.Contains(text, "exact page") {
		t.Fatalf("overlay Playwright skill text missing structured browser-attention handoff guidance: %s", text)
	}
	for _, want := range []string{"fixed emulated viewport", "disposable tab", "create a fresh tab first"} {
		if !strings.Contains(text, want) {
			t.Fatalf("overlay Playwright skill text missing viewport-hygiene guidance for %q: %s", want, text)
		}
	}

	runtimeSkillPath := filepath.Join(overlayRoot, "opencode", "skills", "runtime", "SKILL.md")
	runtimeRaw, err := os.ReadFile(runtimeSkillPath)
	if err != nil {
		t.Fatalf("read overlay runtime skill: %v", err)
	}
	runtimeText := string(runtimeRaw)
	if !strings.Contains(runtimeText, "lcr_runtime") || !strings.Contains(runtimeText, "start_process") || !strings.Contains(runtimeText, "request_browser_attention") {
		t.Fatalf("overlay runtime skill text missing runtime MCP guidance: %s", runtimeText)
	}
	for _, want := range []string{"list_control_capabilities", "describe_control_capability", "propose_control_operation", "get_control_operation"} {
		if !strings.Contains(runtimeText, want) {
			t.Fatalf("overlay runtime skill text missing progressive control guidance for %s: %s", want, runtimeText)
		}
	}
	for _, want := range []string{"Communicating with another engineer session", "engineer.send_prompt", "target_session_id", "Do not make the operator relay"} {
		if !strings.Contains(runtimeText, want) {
			t.Fatalf("overlay runtime skill text missing engineer messaging guidance for %s: %s", want, runtimeText)
		}
	}
	for _, want := range []string{"OpenCode", "Claude Code", "LCAgent", "persists the message", "stay queued until idle"} {
		if !strings.Contains(runtimeText, want) {
			t.Fatalf("overlay runtime skill text missing provider-neutral durable messaging guidance for %s: %s", want, runtimeText)
		}
	}
	for _, want := range []string{"list_lcr_queries", "describe_lcr_query", "run_lcr_query", "persisted snapshots", "Private-category"} {
		if !strings.Contains(runtimeText, want) {
			t.Fatalf("overlay runtime skill text missing progressive query guidance for %s: %s", want, runtimeText)
		}
	}
	if strings.Contains(runtimeText, "original runtime skill") {
		t.Fatalf("overlay runtime skill should not mirror original runtime skill: %s", runtimeText)
	}
}

func TestOpenCodeConfigOverlayDebugSkillShowsShadowPlaywrightSkill(t *testing.T) {
	if _, err := exec.LookPath("opencode"); err != nil {
		t.Skip("opencode not installed")
	}
	version, versionErr := exec.Command("opencode", "--version").Output()
	if versionErr != nil {
		t.Skip("could not read installed opencode version")
	}

	sourceRoot := filepath.Join(t.TempDir(), "opencode")
	sourceSkillsDir := filepath.Join(sourceRoot, "skills")
	if err := os.MkdirAll(filepath.Join(sourceSkillsDir, "helper"), 0o755); err != nil {
		t.Fatalf("mkdir helper skill: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sourceSkillsDir, "helper", "SKILL.md"), []byte("---\nname: \"helper\"\ndescription: \"helper\"\n---\nhelper"), 0o644); err != nil {
		t.Fatalf("write helper skill: %v", err)
	}

	overlayRoot, err := prepareOpenCodeConfigOverlay(t.TempDir(), sourceRoot)
	if err != nil {
		t.Fatalf("prepareOpenCodeConfigOverlay() error = %v", err)
	}
	versionParts := strings.Fields(strings.TrimSpace(string(version)))
	if len(versionParts) > 0 && strings.HasPrefix(strings.TrimPrefix(versionParts[len(versionParts)-1], "v"), "2.") {
		testOpenCodeV2OverlaySkills(t, overlayRoot)
		return
	}

	cmd := exec.Command("opencode", "debug", "skill")
	// opencode also scans the operator's external skill directories
	// (~/.claude/skills, ~/.agents/skills). HOME alone is not enough to keep
	// them out, and their real skill collection pushes this listing past the
	// 64KiB that opencode flushes before exiting, so whichever entries fall
	// past the cut are lost and the skill under test disappears at random.
	// Use opencode's documented escape hatches to make the run hermetic.
	env := withEnvOverride(os.Environ(), "XDG_CONFIG_HOME", overlayRoot)
	env = withEnvOverride(env, "HOME", t.TempDir())
	env = withEnvOverride(env, "OPENCODE_DISABLE_EXTERNAL_SKILLS", "1")
	env = withEnvOverride(env, "OPENCODE_PURE", "1")
	cmd.Env = env
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("opencode debug skill error = %v\n%s", err, output)
	}
	if len(output) >= 64*1024 {
		t.Fatalf("opencode debug skill output reached the %d-byte truncation boundary; the assertions below cannot be trusted", len(output))
	}
	text := string(output)
	// Positive control: the overlay's own helper skill must be listed, so a
	// broken or empty listing fails here instead of misleading the assertions
	// below.
	if !strings.Contains(text, filepath.Join(overlayRoot, "opencode", "skills", "helper", "SKILL.md")) {
		t.Fatalf("debug skill output missing overlay helper skill path (listing may be empty or from another config root): %s", text)
	}
	if !strings.Contains(text, "Use the embedded Playwright MCP tools already wired through Little Control Room") {
		t.Fatalf("debug skill output missing overlay playwright description: %s", text)
	}
	if !strings.Contains(text, filepath.Join(overlayRoot, "opencode", "skills", "playwright", "SKILL.md")) {
		t.Fatalf("debug skill output missing overlay playwright skill path: %s", text)
	}
}

func testOpenCodeV2OverlaySkills(t *testing.T, overlayRoot string) {
	t.Helper()
	projectPath, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	dataHome := t.TempDir()
	cmd, err := buildOpenCodeServerCommandForLaunch(LaunchRequest{
		Provider: ProviderOpenCode, ProjectPath: projectPath, Preset: "safe",
	}, overlayRoot)
	if err != nil {
		t.Fatalf("build v2 overlay server command: %v", err)
	}
	cmd.Env = withEnvOverride(cmd.Env, "XDG_DATA_HOME", dataHome)
	cmd.Env = withEnvOverride(cmd.Env, "HOME", t.TempDir())
	baseURL, password, v2, exited, err := startOpenCodeServerCommandWithAuth(cmd, openCodeRPCTimeout)
	if err != nil {
		t.Fatalf("start v2 overlay server: %v", err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			<-exited
		}
	})
	if !v2 {
		t.Fatal("installed OpenCode v2 reported its v1 server readiness contract")
	}
	session := &openCodeSession{baseURL: baseURL, password: password, apiV2: true, http: newOpenCodeHTTPClient()}
	var agents openCodeAgents
	if err := session.getJSON(t.Context(), "/agent", &agents); err != nil {
		t.Fatalf("GET v2 agents: %v", err)
	}
	time.Sleep(500 * time.Millisecond)
	var skills []struct {
		ID          string `json:"id"`
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	query := url.QueryEscape(projectPath)
	var lastErr error
	for _, path := range []string{"/skill", "/skill?directory=" + query, "/skill?location%5Bdirectory%5D=" + query, "/skill?path=" + query} {
		skills = nil
		if err := session.getJSON(t.Context(), path, &skills); err != nil {
			lastErr = err
			continue
		}
		if len(skills) > 2 {
			break
		}
	}
	if lastErr != nil && len(skills) == 0 {
		t.Fatalf("GET v2 skills: %v", lastErr)
	}
	byID := make(map[string]struct {
		Name        string
		Description string
	}, len(skills))
	for _, skill := range skills {
		key := strings.TrimSpace(skill.ID)
		if key == "" {
			key = strings.TrimSpace(skill.Name)
		}
		byID[key] = struct {
			Name        string
			Description string
		}{Name: skill.Name, Description: skill.Description}
	}
	if _, ok := byID["helper"]; !ok {
		t.Fatalf("v2 skill API is missing the overlay helper skill: %#v", byID)
	}
	playwright := byID["playwright"]
	if !strings.Contains(playwright.Description, "Use the embedded Playwright MCP tools already wired through Little Control Room") {
		t.Fatalf("v2 Playwright skill description = %q", playwright.Description)
	}
}
