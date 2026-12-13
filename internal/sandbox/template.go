package sandbox

import (
	"context"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// DeleteTemplate releases the template's snapshot reference.
func (s *Service) DeleteTemplate(ctx context.Context, principal auth.Principal, key, templateID string) error {
	return s.deleteResource(ctx, principal, key, resourceRef{
		kind: templateKind,
		id:   templateID,
	})
}

func insertTemplate(ctx context.Context, q *dbgen.Queries, snap dbgen.Snapshot, ttl int64) (types.Template, error) {
	if snap.State != "ready" || snap.TenantID == "" {
		return types.Template{}, ErrConflict
	}
	now := time.Now().UTC()
	t := dbgen.Template{
		ID:         newID("tpl-"),
		TenantID:   snap.TenantID,
		SnapshotID: snap.ID,
		CreatedAt:  now.Format(time.RFC3339Nano),
		ExpiresAt:  snapshotExpiresAt(now, ttl),
	}
	if err := store.RequireOne(q.InsertTemplate(ctx, dbgen.InsertTemplateParams(t))); err != nil {
		return types.Template{}, err
	}
	return projectTemplate(t, snap)
}

func getTemplate(ctx context.Context, q *dbgen.Queries, p auth.Principal, id string) (dbgen.GetTemplateRow, error) {
	row, err := q.GetTemplate(ctx, id)
	if err := checkResourceAccess(p, row.Template.TenantID, row.Template.ExpiresAt, err); err != nil {
		return dbgen.GetTemplateRow{}, err
	}
	return row, nil
}

func projectTemplate(t dbgen.Template, snap dbgen.Snapshot) (types.Template, error) {
	created, err := time.Parse(time.RFC3339Nano, t.CreatedAt)
	if err != nil {
		return types.Template{}, err
	}
	return types.Template{
		ID:        t.ID,
		TenantID:  t.TenantID,
		Image:     snap.ImageDigest,
		Shape:     snapshotShape(snap),
		CreatedAt: created,
		ExpiresAt: resourceExpiry(t.ExpiresAt),
	}, nil
}

func projectTemplates[T dbgen.ListTemplatesRow | dbgen.ListTenantTemplatesRow](rows []T, err error) ([]types.Template, error) {
	if err != nil {
		return nil, err
	}
	now := time.Now()
	out := make([]types.Template, 0, len(rows))
	for _, r := range rows {
		row := dbgen.ListTemplatesRow(r)
		if resourceExpired(row.Template.ExpiresAt, now) {
			continue
		}
		view, err := projectTemplate(row.Template, row.Snapshot)
		if err != nil {
			return nil, err
		}
		out = append(out, view)
	}
	return out, nil
}
