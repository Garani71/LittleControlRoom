package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

func TestOpenCodeV2ContextTranscriptReaders(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "opencode-v2.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		CREATE TABLE session_message (
			id TEXT PRIMARY KEY, session_id TEXT, type TEXT, seq INTEGER,
			time_created INTEGER, time_updated INTEGER, data TEXT
		);
		INSERT INTO session_message VALUES
			('u1', 'ses_v2', 'user', 1, 1000, 1000, '{"text":"Review the Strata provider config."}'),
			('a1', 'ses_v2', 'assistant', 2, 2000, 3000, '{"content":[{"type":"reasoning","text":"internal"},{"type":"text","text":"The provider is configured correctly."}]}');
	`)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	ref := dbPath + "#session:ses_v2"
	items, err := contextOpenCodeTranscriptItems(context.Background(), ref)
	if err != nil {
		t.Fatalf("contextOpenCodeTranscriptItems() error = %v", err)
	}
	if len(items) != 2 || items[0].Role != "user" || items[0].Text != "Review the Strata provider config." || items[1].Role != "assistant" || items[1].Text != "The provider is configured correctly." {
		t.Fatalf("context transcript items = %#v", items)
	}
	compact, err := compactContextOpenCodeTranscript(context.Background(), ref)
	if err != nil {
		t.Fatalf("compactContextOpenCodeTranscript() error = %v", err)
	}
	if !strings.Contains(compact, "user: Review the Strata provider config.") || !strings.Contains(compact, "assistant: The provider is configured correctly.") || strings.Contains(compact, "internal") {
		t.Fatalf("compact context transcript = %q", compact)
	}
}
