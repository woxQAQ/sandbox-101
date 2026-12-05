package sandbox

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"maps"
	"time"

	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
)

type Settings struct {
	Env                map[string]string           `json:"env"`
	Policy             egress.Policy               `json:"policy"`
	Secrets            map[string]egress.Injection `json:"secrets,omitempty"`
	CredentialsVersion string                      `json:"credentials_version,omitempty"` // Frozen credential reference; values stay in the credential store.
	TTLSeconds         int64                       `json:"ttl_seconds"`
	OnExpire           string                      `json:"on_expire"`
	AutoRenew          bool                        `json:"auto_renew"`
	Deadline           time.Time                   `json:"deadline"`
	PausedUntil        time.Time                   `json:"paused_until"`
	Generation         string                      `json:"generation"`
	Instance           string                      `json:"instance"`
	ActiveEpoch        string                      `json:"active_epoch,omitempty"`
}

// GuestEnv returns the guest-visible environment variables: plain settings.Env
// combined with harmless secret placeholders derived from settings.Secrets.
func (s Settings) GuestEnv() map[string]string {
	out := make(map[string]string, len(s.Env)+len(s.Secrets))
	maps.Copy(out, s.Env)
	for name, descriptor := range s.Secrets {
		if descriptor.Placeholder != "" {
			out[name] = descriptor.Placeholder
		}
	}
	return out
}

func sandboxOwner(ctx context.Context, query store.DBTX, id string) (string, error) {
	return dbgen.New(query).SandboxOwner(ctx, id)
}

func LoadSettings(ctx context.Context, query store.TransactionalDB, id string) (Settings, error) {
	return store.WithReadTx(ctx, query, func(tx *sql.Tx) (Settings, error) {
		return loadSettingsInTx(ctx, tx, id)
	})
}

func loadSettingsInTx(ctx context.Context, tx *sql.Tx, id string) (Settings, error) {
	row, err := dbgen.New(tx).GetSettings(ctx, id)
	if err != nil {
		return Settings{}, err
	}
	s, present, err := store.UnmarshalDoc[Settings](row.Settings)
	if err != nil {
		return Settings{}, err
	}
	if !present || s.Generation != row.Generation {
		return Settings{}, fmt.Errorf("sandbox %s settings generation changed", id)
	}
	return s, nil
}

func insertSettings(ctx context.Context, tx *sql.Tx, id string, s Settings) error {
	return store.RequireOne(dbgen.New(tx).InsertSandboxSettings(ctx, dbgen.InsertSandboxSettingsParams{
		ID:                 id,
		SettingsGeneration: optionalID(s.Generation),
		Settings:           workflow.Encode(s),
	}))
}

func matchSettings(ctx context.Context, tx *sql.Tx, id string, expected Settings) error {
	current, err := loadSettingsInTx(ctx, tx, id)
	if err != nil {
		return err
	}
	if !bytes.Equal(workflow.Encode(current), workflow.Encode(expected)) {
		return fmt.Errorf("sandbox %s settings changed", id)
	}
	return nil
}

func replaceSettings(ctx context.Context, tx *sql.Tx, id string, before, after Settings) error {
	if err := matchSettings(ctx, tx, id, before); err != nil {
		return err
	}
	if err := store.RequireOne(dbgen.New(tx).ReplaceSettings(ctx, dbgen.ReplaceSettingsParams{
		ID:                   id,
		SettingsGeneration:   optionalID(after.Generation),
		Settings:             workflow.Encode(after),
		SettingsGeneration_2: optionalID(before.Generation),
	})); err != nil {
		return err
	}
	return matchSettings(ctx, tx, id, after)
}

// LifecycleFence returns the operation ID that currently blocks data and configuration
// admission for this sandbox. sql.ErrNoRows means no operation holds the fence.
func LifecycleFence(ctx context.Context, query store.DBTX, id string) (string, error) {
	return dbgen.New(query).GetFence(ctx, id)
}

// insertFence claims the sandbox's single fence slot for one operation.
func insertFence(ctx context.Context, tx *sql.Tx, sandboxID, operationID string) error {
	return store.RequireOne(dbgen.New(tx).InsertFence(ctx, dbgen.InsertFenceParams{
		FenceOperationID: optionalID(operationID),
		ID:               sandboxID,
	}))
}

// upsertFence hands the fence slot to the next operation in the caller's workflow.
func upsertFence(ctx context.Context, tx *sql.Tx, sandboxID, operationID string) error {
	return store.RequireOne(dbgen.New(tx).UpsertFence(ctx, dbgen.UpsertFenceParams{
		FenceOperationID: optionalID(operationID),
		ID:               sandboxID,
	}))
}

// deleteFence releases the fence only under its owning operation.
func deleteFence(ctx context.Context, tx *sql.Tx, sandboxID, operationID string) error {
	return store.RequireOne(dbgen.New(tx).DeleteFence(ctx, dbgen.DeleteFenceParams{
		ID:               sandboxID,
		FenceOperationID: optionalID(operationID),
	}))
}

// clearSettings retires settings that still carry one unchanged generation,
// so the next guarded insert can claim the column pair.
func clearSettings(ctx context.Context, tx *sql.Tx, sandboxID, generation string) error {
	return store.RequireOne(dbgen.New(tx).ClearSettings(ctx, dbgen.ClearSettingsParams{
		ID:                 sandboxID,
		SettingsGeneration: optionalID(generation),
	}))
}
