package sandbox

import (
	"context"
	"errors"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

// ExpireLeases pauses or releases running sandboxes whose lease deadline has
// elapsed and releases paused sandboxes whose paused_until has elapsed.
func (s *Service) ExpireLeases(ctx context.Context) error {
	now := time.Now().UTC()
	var result error

	running, err := dbgen.New(s.database).ListSandboxesByState(ctx, types.StateRunning)
	if err != nil {
		return err
	}
	for _, row := range running {
		settings, present, err := store.UnmarshalDoc[Settings](row.Settings)
		if err != nil || !present || now.Before(settings.Deadline) {
			continue
		}
		principal := auth.Principal{
			Root:     true,
			TenantID: row.TenantID,
		}
		switch settings.OnExpire {
		case types.OnExpirePause:
			if _, err := s.pauseLocked(ctx, pauseParams{
				Principal:        principal,
				SandboxID:        row.ID,
				ExpectedDeadline: settings.Deadline,
			}); err != nil && !errors.Is(err, ErrConflict) {
				result = errors.Join(result, err)
			}
		default:
			if _, err := s.releaseLocked(ctx, releaseParams{
				Principal:        principal,
				SandboxID:        row.ID,
				ExpectedDeadline: settings.Deadline,
			}); err != nil && !errors.Is(err, ErrConflict) {
				result = errors.Join(result, err)
			}
		}
	}

	paused, err := dbgen.New(s.database).ListSandboxesByState(ctx, types.StatePaused)
	if err != nil {
		return errors.Join(result, err)
	}
	for _, row := range paused {
		settings, present, err := store.UnmarshalDoc[Settings](row.Settings)
		if err != nil || !present || now.Before(settings.PausedUntil) {
			continue
		}
		principal := auth.Principal{
			Root:     true,
			TenantID: row.TenantID,
		}
		if _, err := s.releaseLocked(ctx, releaseParams{
			Principal:        principal,
			SandboxID:        row.ID,
			ExpectedDeadline: settings.PausedUntil,
		}); err != nil && !errors.Is(err, ErrConflict) {
			result = errors.Join(result, err)
		}
	}
	return result
}
