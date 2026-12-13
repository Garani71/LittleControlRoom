package opencodesqlite

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"
)

func TestReadSessionsPrefersV2RowsInMixedDatabase(t *testing.T) {
	t.Parallel()
	db := openReaderFixture(t)
	ctx := context.Background()
	_, err := db.ExecContext(ctx, `
		CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT NOT NULL);
		CREATE TABLE session (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, time_created INTEGER, time_updated INTEGER, time_archived INTEGER);
		CREATE TABLE session_v2 (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, time_created INTEGER, time_updated INTEGER, time_archived INTEGER);
		CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, time_updated INTEGER, data TEXT);
		CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT, session_id TEXT, time_created INTEGER, time_updated INTEGER, data TEXT);
		CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, type TEXT, seq INTEGER, time_created INTEGER, time_updated INTEGER, data TEXT);
		CREATE TABLE session_part (message_id TEXT, session_id TEXT, ordinal INTEGER, time_created INTEGER, time_updated INTEGER, data TEXT);
		INSERT INTO project VALUES ('p', '/repo');
		INSERT INTO session VALUES ('same', 'p', '/legacy', 100, 200, NULL);
		INSERT INTO session VALUES ('legacy-only', 'p', '/legacy-only', 100, 200, NULL);
		INSERT INTO session_v2 VALUES ('same', 'p', '/v2', 300, 400, NULL);
		INSERT INTO session_v2 VALUES ('v2-only', 'p', '/v2-only', 300, 400, NULL);
		INSERT INTO message VALUES ('old-same', 'same', 100, 500, '{"role":"user"}');
		INSERT INTO part VALUES ('old-part', 'old-same', 'same', 100, 500, '{"type":"text","text":"old"}');
		INSERT INTO session_message VALUES ('new-same', 'same', 'user', 1, 1000, 1100, '{"text":"new"}');
		INSERT INTO session_part VALUES ('new-same', 'same', 0, 1000, 1200, '{"type":"text","text":"new"}');
	`)
	if err != nil {
		t.Fatal(err)
	}
	sessions, err := ReadSessions(ctx, db)
	if err != nil {
		t.Fatalf("ReadSessions() error = %v", err)
	}
	got := map[string]Session{}
	for _, session := range sessions {
		got[session.ID] = session
	}
	if len(got) != 3 {
		t.Fatalf("sessions = %#v, want the two v2 sessions and one v1-only session", got)
	}
	if session := got["same"]; session.Generation != GenerationV2 || session.Directory != "/v2" {
		t.Fatalf("overlapping session = %+v, want v2 record", session)
	}
	if session := got["legacy-only"]; session.Generation != GenerationV1 {
		t.Fatalf("v1-only session = %+v, want v1 record", session)
	}
	if session := got["v2-only"]; session.Generation != GenerationV2 {
		t.Fatalf("v2-only session = %+v, want v2 record", session)
	}
}

func TestReadMessagesPrefersV2ButRetainsV1OnlySessions(t *testing.T) {
	t.Parallel()
	db := openReaderFixture(t)
	ctx := context.Background()
	_, err := db.ExecContext(ctx, `
		CREATE TABLE session (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, time_created INTEGER, time_updated INTEGER, time_archived INTEGER);
		CREATE TABLE session_v2 (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, time_created INTEGER, time_updated INTEGER, time_archived INTEGER);
		CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, time_updated INTEGER, data TEXT);
		CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT, session_id TEXT, time_created INTEGER, time_updated INTEGER, data TEXT);
		CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, type TEXT, seq INTEGER, time_created INTEGER, time_updated INTEGER, data TEXT);
		CREATE TABLE session_part (message_id TEXT, session_id TEXT, ordinal INTEGER, time_created INTEGER, time_updated INTEGER, data TEXT);
		INSERT INTO session VALUES ('same', 'p', '/repo', 100, 200, NULL);
		INSERT INTO session VALUES ('legacy-only', 'p', '/repo', 100, 200, NULL);
		INSERT INTO session_v2 VALUES ('same', 'p', '/repo', 300, 400, NULL);
		INSERT INTO message VALUES ('old', 'same', 100, 200, '{"role":"user"}');
		INSERT INTO part VALUES ('old-part', 'old', 'same', 100, 200, '{"type":"text","text":"stale v1 prompt"}');
		INSERT INTO message VALUES ('legacy', 'legacy-only', 100, 200, '{"role":"user"}');
		INSERT INTO part VALUES ('legacy-part', 'legacy', 'legacy-only', 100, 200, '{"type":"text","text":"legacy prompt"}');
		INSERT INTO session_message VALUES ('new-1', 'same', 'user', 1, 2000, 2000, '{"text":"earlier v2 prompt"}');
		INSERT INTO session_message VALUES ('new-2', 'same', 'user', 2, 1000, 1000, '{"text":"latest v2 prompt"}');
	`)
	if err != nil {
		t.Fatal(err)
	}
	messages, err := ReadMessages(ctx, db, "same", true, 1)
	if err != nil {
		t.Fatalf("ReadMessages(v2) error = %v", err)
	}
	if len(messages) != 1 || messages[0].ID != "new-2" || messages[0].Role() != "user" || messages[0].VisibleText() != "latest v2 prompt" {
		t.Fatalf("latest v2 message = %#v", messages)
	}
	legacy, err := ReadMessages(ctx, db, "legacy-only", false, 0)
	if err != nil {
		t.Fatalf("ReadMessages(v1) error = %v", err)
	}
	if len(legacy) != 1 || legacy[0].Generation != GenerationV1 || legacy[0].VisibleText() != "legacy prompt" {
		t.Fatalf("legacy message = %#v", legacy)
	}
}

func TestReadMessagesSupportsV2MessageTablesWithoutSessionV2(t *testing.T) {
	t.Parallel()
	db := openReaderFixture(t)
	_, err := db.Exec(`
		CREATE TABLE session (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, time_created INTEGER, time_updated INTEGER, time_archived INTEGER);
		CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, type TEXT, seq INTEGER, time_created INTEGER, time_updated INTEGER, data TEXT);
		INSERT INTO session VALUES ('hybrid', 'p', '/repo', 100, 200, NULL);
		INSERT INTO session_message VALUES ('m', 'hybrid', 'user', 1, 1000, 1000, '{"text":"v2 message"}');
	`)
	if err != nil {
		t.Fatal(err)
	}
	messages, err := ReadMessages(context.Background(), db, "hybrid", false, 0)
	if err != nil {
		t.Fatalf("ReadMessages() error = %v", err)
	}
	if len(messages) != 1 || messages[0].Generation != GenerationV2 || messages[0].VisibleText() != "v2 message" {
		t.Fatalf("hybrid messages = %#v", messages)
	}
}

func openReaderFixture(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "opencode.db"))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}
