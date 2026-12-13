package opencodesqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
)

var ErrUnsupportedSchema = errors.New("unsupported OpenCode database schema")

type Generation int

const (
	GenerationV1 Generation = 1
	GenerationV2 Generation = 2
)

type Schema struct {
	V1Sessions bool
	V2Sessions bool
	V1Messages bool
	V1Parts    bool
	V2Messages bool
	V2Parts    bool
	tables     map[string]map[string]bool
}

type Session struct {
	ID           string
	Directory    string
	Worktree     string
	TimeCreated  int64
	TimeUpdated  int64
	TimeArchived int64
	Archived     bool
	MaxMessageAt int64
	MaxPartAt    int64
	Generation   Generation
}

type Message struct {
	ID          string
	Type        string
	Seq         int64
	TimeCreated int64
	TimeUpdated int64
	Data        json.RawMessage
	Parts       []json.RawMessage
	Generation  Generation
}

func DetectSchema(ctx context.Context, db *sql.DB) (Schema, error) {
	rows, err := db.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type = 'table'`)
	if err != nil {
		return Schema{}, err
	}
	tables := map[string]map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			_ = rows.Close()
			return Schema{}, err
		}
		tables[name] = map[string]bool{}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return Schema{}, err
	}
	if err := rows.Close(); err != nil {
		return Schema{}, err
	}
	for _, table := range []string{"session", "session_v2", "message", "part", "session_message", "session_part", "project"} {
		if _, ok := tables[table]; !ok {
			continue
		}
		columns, err := db.QueryContext(ctx, `PRAGMA table_info("`+table+`")`)
		if err != nil {
			return Schema{}, err
		}
		for columns.Next() {
			var cid, notNull, primaryKey int
			var name, dataType string
			var defaultValue sql.NullString
			if err := columns.Scan(&cid, &name, &dataType, &notNull, &defaultValue, &primaryKey); err != nil {
				_ = columns.Close()
				return Schema{}, err
			}
			tables[table][name] = true
		}
		if err := columns.Err(); err != nil {
			_ = columns.Close()
			return Schema{}, err
		}
		if err := columns.Close(); err != nil {
			return Schema{}, err
		}
	}
	_, hasV1Sessions := tables["session"]
	_, hasV2Sessions := tables["session_v2"]
	_, hasV1Messages := tables["message"]
	_, hasV1Parts := tables["part"]
	_, hasV2Messages := tables["session_message"]
	_, hasV2Parts := tables["session_part"]
	schema := Schema{
		V1Sessions: hasV1Sessions,
		V2Sessions: hasV2Sessions,
		V1Messages: hasV1Messages,
		V1Parts:    hasV1Parts,
		V2Messages: hasV2Messages,
		V2Parts:    hasV2Parts,
		tables:     tables,
	}
	return schema, nil
}

func ReadSessions(ctx context.Context, db *sql.DB) ([]Session, error) {
	schema, err := DetectSchema(ctx, db)
	if err != nil {
		return nil, err
	}
	if !schema.V1Sessions && !schema.V2Sessions {
		return nil, fmt.Errorf("%w: no session table", ErrUnsupportedSchema)
	}
	var sessions []Session
	if schema.V1Sessions {
		query, args, err := schema.sessionQuery("session", GenerationV1, schema.V2Sessions)
		if err != nil {
			return nil, err
		}
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, fmt.Errorf("query OpenCode v1 sessions: %w", err)
		}
		read, err := scanSessions(rows, GenerationV1)
		closeErr := rows.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		sessions = append(sessions, read...)
	}
	if schema.V2Sessions {
		query, args, err := schema.sessionQuery("session_v2", GenerationV2, false)
		if err != nil {
			return nil, err
		}
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, fmt.Errorf("query OpenCode v2 sessions: %w", err)
		}
		read, err := scanSessions(rows, GenerationV2)
		closeErr := rows.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		sessions = append(sessions, read...)
	}
	return sessions, nil
}

func (s Schema) sessionQuery(sessionTable string, generation Generation, excludeV2 bool) (string, []any, error) {
	columns := s.tables[sessionTable]
	for _, required := range []string{"id", "directory", "time_created", "time_updated"} {
		if !columns[required] {
			return "", nil, fmt.Errorf("%w: %s.%s column is missing", ErrUnsupportedSchema, sessionTable, required)
		}
	}
	projectJoin := ""
	projectWorktree := "''"
	if s.tables["project"]["id"] && s.tables["project"]["worktree"] && columns["project_id"] {
		projectJoin = " LEFT JOIN project p ON p.id = s.project_id"
		projectWorktree = "p.worktree"
	}
	archived := "NULL"
	if columns["time_archived"] {
		archived = "s.time_archived"
	}
	messageTable, partTable := "message", "part"
	if generation == GenerationV2 {
		messageTable, partTable = "session_message", "session_part"
	}
	messageAt := s.activityTimeExpression(messageTable, "m")
	partAt := s.activityTimeExpression(partTable, "pt")
	where := ""
	if excludeV2 {
		where = " WHERE NOT EXISTS (SELECT 1 FROM session_v2 v2 WHERE v2.id = s.id)"
	}
	query := `SELECT s.id, s.directory, ` + projectWorktree + `, s.time_created, s.time_updated, ` + archived + `, ` +
		messageAt + `, ` + partAt + ` FROM ` + sessionTable + ` s` + projectJoin + where
	return query, nil, nil
}

func (s Schema) activityTimeExpression(table, alias string) string {
	columns := s.tables[table]
	if len(columns) == 0 || !columns["session_id"] {
		return "0"
	}
	timeColumn := ""
	if columns["time_updated"] {
		timeColumn = "time_updated"
	} else if columns["time_created"] {
		timeColumn = "time_created"
	}
	if timeColumn == "" {
		return "0"
	}
	return `COALESCE((SELECT MAX(` + alias + `.` + timeColumn + `) FROM ` + table + ` ` + alias + ` WHERE ` + alias + `.session_id = s.id), 0)`
}

func scanSessions(rows *sql.Rows, generation Generation) ([]Session, error) {
	var sessions []Session
	for rows.Next() {
		var session Session
		var archived sql.NullInt64
		var worktree sql.NullString
		if err := rows.Scan(&session.ID, &session.Directory, &worktree, &session.TimeCreated, &session.TimeUpdated, &archived, &session.MaxMessageAt, &session.MaxPartAt); err != nil {
			return nil, fmt.Errorf("scan OpenCode sessions: %w", err)
		}
		if worktree.Valid {
			session.Worktree = worktree.String
		}
		if archived.Valid {
			session.TimeArchived = archived.Int64
			session.Archived = archived.Int64 > 0
		}
		session.Generation = generation
		sessions = append(sessions, session)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read OpenCode sessions: %w", err)
	}
	return sessions, nil
}

func ReadMessages(ctx context.Context, db *sql.DB, sessionID string, newest bool, limit int) ([]Message, error) {
	schema, err := DetectSchema(ctx, db)
	if err != nil {
		return nil, err
	}
	useV2 := false
	if schema.V2Messages {
		if schema.V2Sessions {
			var count int
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM session_v2 WHERE id = ?`, sessionID).Scan(&count); err != nil {
				return nil, err
			}
			useV2 = count > 0
		}
		if !useV2 {
			var count int
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM session_message WHERE session_id = ?`, sessionID).Scan(&count); err != nil {
				return nil, err
			}
			useV2 = count > 0
		}
	}
	if useV2 {
		return readMessages(ctx, db, schema, sessionID, newest, limit, GenerationV2)
	}
	if schema.V1Messages {
		return readMessages(ctx, db, schema, sessionID, newest, limit, GenerationV1)
	}
	if schema.V2Sessions && schema.V2Messages {
		return []Message{}, nil
	}
	return nil, fmt.Errorf("%w: no message table", ErrUnsupportedSchema)
}

func readMessages(ctx context.Context, db *sql.DB, schema Schema, sessionID string, newest bool, limit int, generation Generation) ([]Message, error) {
	table := "message"
	if generation == GenerationV2 {
		table = "session_message"
	}
	columns := schema.tables[table]
	for _, required := range []string{"id", "session_id", "data"} {
		if !columns[required] {
			return nil, fmt.Errorf("%w: %s.%s column is missing", ErrUnsupportedSchema, table, required)
		}
	}
	timeColumn := "rowid"
	if columns["time_created"] {
		timeColumn = "time_created"
	}
	orderColumn := timeColumn
	if generation == GenerationV2 && columns["seq"] {
		orderColumn = "seq"
	}
	updatedColumn := "0"
	if columns["time_updated"] {
		updatedColumn = "time_updated"
	} else if columns["time_created"] {
		updatedColumn = "time_created"
	}
	seqColumn := "0"
	if columns["seq"] {
		seqColumn = "seq"
	}
	typeColumn := "''"
	if columns["type"] {
		typeColumn = "type"
	}
	ordering := "ASC"
	if newest {
		ordering = "DESC"
	}
	query := `SELECT id, ` + typeColumn + `, ` + seqColumn + `, ` + timeColumn + `, ` + updatedColumn + `, data FROM ` + table + ` WHERE session_id = ? ORDER BY ` + orderColumn + ` ` + ordering + `, id ` + ordering
	args := []any{sessionID}
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query OpenCode messages: %w", err)
	}
	var messages []Message
	for rows.Next() {
		var message Message
		var data string
		if err := rows.Scan(&message.ID, &message.Type, &message.Seq, &message.TimeCreated, &message.TimeUpdated, &data); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan OpenCode messages: %w", err)
		}
		message.Data = json.RawMessage(data)
		message.Generation = generation
		messages = append(messages, message)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("read OpenCode messages: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if newest {
		for i, j := 0, len(messages)-1; i < j; i, j = i+1, j-1 {
			messages[i], messages[j] = messages[j], messages[i]
		}
	}
	partTable := "part"
	if generation == GenerationV2 {
		partTable = "session_part"
	}
	partColumns := schema.tables[partTable]
	if len(partColumns) > 0 && partColumns["message_id"] && partColumns["data"] && len(messages) > 0 {
		ids := make(map[string]*Message, len(messages))
		for i := range messages {
			ids[messages[i].ID] = &messages[i]
		}
		partQuery := `SELECT message_id, data FROM ` + partTable + ` WHERE message_id IN (` + placeholders(len(messages)) + `)`
		partArgs := make([]any, 0, len(messages))
		for _, message := range messages {
			partArgs = append(partArgs, message.ID)
		}
		if partColumns["ordinal"] {
			partQuery += ` ORDER BY message_id, ordinal`
		} else if partColumns["time_created"] {
			partQuery += ` ORDER BY message_id, time_created, rowid`
		}
		parts, err := db.QueryContext(ctx, partQuery, partArgs...)
		if err != nil {
			return nil, fmt.Errorf("query OpenCode message parts: %w", err)
		}
		for parts.Next() {
			var messageID, data string
			if err := parts.Scan(&messageID, &data); err != nil {
				_ = parts.Close()
				return nil, fmt.Errorf("scan OpenCode message parts: %w", err)
			}
			if message := ids[messageID]; message != nil {
				message.Parts = append(message.Parts, json.RawMessage(data))
			}
		}
		if err := parts.Err(); err != nil {
			_ = parts.Close()
			return nil, fmt.Errorf("read OpenCode message parts: %w", err)
		}
		if err := parts.Close(); err != nil {
			return nil, err
		}
	}
	return messages, nil
}

func placeholders(count int) string {
	if count <= 0 {
		return ""
	}
	return strings.TrimSuffix(strings.Repeat("?,", count), ",")
}

func (m Message) Role() string {
	if m.Generation == GenerationV2 {
		switch strings.ToLower(strings.TrimSpace(m.Type)) {
		case "user", "assistant":
			return strings.ToLower(strings.TrimSpace(m.Type))
		default:
			return ""
		}
	}
	var data struct {
		Role string `json:"role"`
	}
	if json.Unmarshal(m.Data, &data) != nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(data.Role))
}

func (m Message) VisibleText() string {
	if m.Generation == GenerationV2 {
		var data struct {
			Text    string `json:"text"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if json.Unmarshal(m.Data, &data) == nil {
			if m.Role() == "user" && strings.TrimSpace(data.Text) != "" {
				return data.Text
			}
			var parts []string
			for _, part := range data.Content {
				if part.Type == "text" && strings.TrimSpace(part.Text) != "" {
					parts = append(parts, part.Text)
				}
			}
			if len(parts) > 0 {
				return strings.Join(parts, "\n\n")
			}
		}
	}
	var parts []string
	for _, raw := range m.Parts {
		var part struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(raw, &part) == nil && part.Type == "text" && strings.TrimSpace(part.Text) != "" {
			parts = append(parts, part.Text)
		}
	}
	return strings.Join(parts, "\n\n")
}

func (s Schema) HasTable(name string) bool {
	return len(s.tables[name]) > 0
}

func (s Schema) Tables() []string {
	tables := make([]string, 0, len(s.tables))
	for table := range s.tables {
		tables = append(tables, table)
	}
	sort.Strings(tables)
	return tables
}
