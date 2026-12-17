package store

import (
	"encoding/base64"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/store/internal/dbgen"
	"github.com/woxQAQ/silo/types"
)

type position struct {
	created string
	id      string
}

func (p position) cursor() string {
	return base64.RawURLEncoding.EncodeToString([]byte(p.created + "\x00" + p.id))
}

func parsePosition(cursor string) (position, error) {
	if cursor == "" {
		return position{}, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return position{}, invalid("store.cursor")
	}
	created, id, ok := strings.Cut(string(b), "\x00")
	if !ok || id == "" {
		return position{}, invalid("store.cursor")
	}
	if _, err = time.Parse(timestamp, created); err != nil {
		return position{}, invalid("store.cursor")
	}
	return position{created, id}, nil
}

func stateFilter[S interface {
	~string
	Valid() bool
}](states []S) (string, error) {
	if len(states) == 0 {
		return "", nil
	}
	var b strings.Builder
	b.WriteByte(',')
	for _, s := range states {
		if !s.Valid() {
			return "", invalid("store.state")
		}
		b.WriteString(string(s))
		b.WriteByte(',')
	}
	return b.String(), nil
}

// Fetch one extra match before advertising a next page. Advancing by the last
// returned key also works when that row is deleted between calls.
func page[T any](cursor string, limit int, fetch func(position, int64) ([]T, error), key func(T) position) ([]T, string, error) {
	if limit < 0 {
		return nil, "", invalid("store.limit")
	}
	after, err := parsePosition(cursor)
	if err != nil {
		return nil, "", err
	}
	maxRows := int64(-1)
	if limit > 0 {
		maxRows = int64(limit) + 1
		if maxRows < 0 {
			return nil, "", invalid("store.limit")
		}
	}
	rows, err := fetch(after, maxRows)
	if err != nil {
		return nil, "", err
	}
	if limit > 0 && len(rows) > limit {
		return rows[:limit], key(rows[limit-1]).cursor(), nil
	}
	return rows, "", nil
}

func (r reader) ListImages(req types.ListImagesRequest) ([]ImageRecord, string, error) {
	states, err := stateFilter(req.States)
	if err != nil {
		return nil, "", err
	}
	return page(req.Cursor, req.Limit, func(p position, n int64) ([]ImageRecord, error) {
		rows, err := r.q.ListImages(r.ctx, dbgen.ListImagesParams{
			AfterTime: p.created,
			AfterID:   p.id,
			States:    states,
			MaxRows:   n,
		})
		return records(rows, err, image)
	}, func(v ImageRecord) position {
		return position{stamp(v.Image.CreatedAt), v.Image.Digest}
	})
}

func (r reader) ListSnapshots(ns string, req types.ListSnapshotsRequest) ([]SnapshotRecord, string, error) {
	states, err := stateFilter(req.States)
	if err != nil {
		return nil, "", err
	}
	return page(req.Cursor, req.Limit, func(p position, n int64) ([]SnapshotRecord, error) {
		rows, err := r.q.ListVisibleSnapshotsByNamespace(r.ctx, dbgen.ListVisibleSnapshotsByNamespaceParams{
			Namespace: ns,
			AfterTime: p.created,
			AfterID:   p.id,
			States:    states,
			Source:    req.SourceSandboxID,
			MaxRows:   n,
		})
		return records(rows, err, snapshot)
	}, func(v SnapshotRecord) position {
		return position{stamp(v.Snapshot.CreatedAt), v.Snapshot.ID}
	})
}

func matchesLabels(have, want map[string]string) bool {
	for k, v := range want {
		if value, ok := have[k]; !ok || value != v {
			return false
		}
	}
	return true
}

func (r reader) ListSandboxes(ns string, req types.ListSandboxesRequest) ([]SandboxRecord, string, error) {
	states, err := stateFilter(req.States)
	if err != nil {
		return nil, "", err
	}
	return page(req.Cursor, req.Limit, func(p position, n int64) ([]SandboxRecord, error) {
		query := dbgen.ListSandboxesByNamespaceParams{
			Namespace: ns,
			States:    states,
			AfterTime: p.created,
			AfterID:   p.id,
			MaxRows:   n,
		}
		if len(req.Labels) > 0 {
			query.MaxRows = 128
		}
		out := []SandboxRecord{}
		for {
			rows, err := r.q.ListSandboxesByNamespace(r.ctx, query)
			if err != nil {
				return nil, dbError(err)
			}
			for _, row := range rows {
				rec, err := sandbox(row, nil)
				if err != nil {
					return nil, err
				}
				if matchesLabels(rec.Sandbox.Labels, req.Labels) {
					out = append(out, rec)
					if int64(len(out)) == n {
						return out, nil
					}
				}
			}
			if len(req.Labels) == 0 || int64(len(rows)) < query.MaxRows {
				return out, nil
			}
			last := rows[len(rows)-1]
			query.AfterTime, query.AfterID = last.CreatedAt, last.ID
		}
	}, func(v SandboxRecord) position {
		return position{stamp(v.Sandbox.CreatedAt), v.Sandbox.ID}
	})
}
