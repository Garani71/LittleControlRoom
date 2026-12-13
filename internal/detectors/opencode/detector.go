package opencode

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"time"

	"lcroom/internal/model"
	"lcroom/internal/opencodesqlite"
	"lcroom/internal/scanner"
)

type Detector struct {
	opencodeHome string
}

func New(opencodeHome string) *Detector {
	return &Detector{opencodeHome: opencodeHome}
}

func (d *Detector) Name() string {
	return "opencode"
}

func (d *Detector) Detect(ctx context.Context, scope scanner.PathScope) (map[string]*model.DetectorProjectActivity, error) {
	dbPath := filepath.Join(d.opencodeHome, "opencode.db")
	if _, err := os.Stat(dbPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]*model.DetectorProjectActivity{}, nil
		}
		return nil, err
	}

	db, err := opencodesqlite.Open(dbPath)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	sessions, err := opencodesqlite.ReadSessions(ctx, db)
	if err != nil {
		return nil, err
	}
	results := map[string]*model.DetectorProjectActivity{}
	for _, record := range sessions {
		if record.Archived {
			continue
		}

		projectPath := record.Directory
		if projectPath == "" {
			projectPath = record.Worktree
		}
		if projectPath == "" {
			continue
		}
		projectPath = filepath.Clean(projectPath)
		if !scope.Allows(projectPath) {
			continue
		}

		entry, ok := results[projectPath]
		if !ok {
			entry = &model.DetectorProjectActivity{
				ProjectPath: projectPath,
				Source:      d.Name(),
			}
			results[projectPath] = entry
		}

		startedAt := unixToTimeFlexible(record.TimeCreated)
		activityUpdatedAt := record.TimeUpdated
		if record.MaxMessageAt > 0 || record.MaxPartAt > 0 {
			activityUpdatedAt = record.MaxMessageAt
			if record.MaxPartAt > activityUpdatedAt {
				activityUpdatedAt = record.MaxPartAt
			}
		}
		updatedAt := unixToTimeFlexible(activityUpdatedAt)

		session := model.NormalizeSessionEvidenceIdentity(model.SessionEvidence{
			SessionID:           record.ID,
			ProjectPath:         projectPath,
			DetectedProjectPath: projectPath,
			SessionFile:         dbPath + "#session:" + record.ID,
			Format:              "opencode_db",
			StartedAt:           startedAt,
			LastEventAt:         updatedAt,
			ErrorCount:          0,
		})
		entry.Sessions = append(entry.Sessions, session)
		entry.Artifacts = append(entry.Artifacts, model.ArtifactEvidence{
			Path:      dbPath,
			Kind:      "opencode_sqlite",
			UpdatedAt: updatedAt,
			Note:      "OpenCode session metadata from opencode.db",
		})
		if updatedAt.After(entry.LastActivity) {
			entry.LastActivity = updatedAt
		}
	}
	for _, entry := range results {
		sort.Slice(entry.Sessions, func(i, j int) bool {
			return entry.Sessions[i].LastEventAt.After(entry.Sessions[j].LastEventAt)
		})
		dedupeArtifacts(entry)
	}

	return results, nil
}

func dedupeArtifacts(a *model.DetectorProjectActivity) {
	seen := map[string]struct{}{}
	out := make([]model.ArtifactEvidence, 0, len(a.Artifacts))
	for _, artifact := range a.Artifacts {
		key := artifact.Kind + "|" + artifact.Path
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, artifact)
	}
	a.Artifacts = out
}

func unixToTimeFlexible(v int64) time.Time {
	if v <= 0 {
		return time.Time{}
	}
	if v > 9_999_999_999 {
		sec := v / 1000
		ms := v % 1000
		return time.Unix(sec, ms*int64(time.Millisecond))
	}
	return time.Unix(v, 0)
}
