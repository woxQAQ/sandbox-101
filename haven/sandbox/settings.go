package sandbox

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"time"

	"github.com/woxQAQ/haven/egress"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/sandbox/internal/dbgen"
	"github.com/woxQAQ/haven/store"
)

type Settings struct {
	Env         map[string]string           `json:"env"`
	Policy      egress.Policy               `json:"policy"`
	Secrets     map[string]egress.Injection `json:"secrets,omitempty"`
	TTLSeconds  int64                       `json:"ttl_seconds"`
	OnExpire    string                      `json:"on_expire"`
	AutoRenew   bool                        `json:"auto_renew"`
	Deadline    time.Time                   `json:"deadline"`
	PausedUntil time.Time                   `json:"paused_until"`
	Generation  string                      `json:"generation"`
	Instance    string                      `json:"instance"`
	ActiveEpoch string                      `json:"active_epoch,omitempty"`
}

func (s Settings) hasCredentials(secrets map[string]egress.Secret) bool {
	for name, descriptor := range s.Secrets {
		secret := secrets[name]
		if secret.Value == "" || secret.Header != descriptor.Header || secret.Placeholder != descriptor.Placeholder || !reflect.DeepEqual(secret.Hosts, descriptor.Hosts) {
			return false
		}
	}
	return true
}

func sandboxOwner(ctx context.Context, query store.DBTX, id string) (string, error) {
	return dbgen.New(query).SandboxOwner(ctx, id)
}

func LoadSettings(ctx context.Context, query store.TransactionalDB, id string) (Settings, error) {
	return store.WithReadTx(ctx, query, func(tx *sql.Tx) (Settings, error) {
		return LoadSettingsInTx(ctx, tx, id)
	})
}

func LoadSettingsInTx(ctx context.Context, tx *sql.Tx, id string) (Settings, error) {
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
		SandboxID:  id,
		Generation: s.Generation,
		Settings:   operation.Encode(s),
	}))
}

func matchSettings(ctx context.Context, tx *sql.Tx, id string, expected Settings) error {
	current, err := LoadSettingsInTx(ctx, tx, id)
	if err != nil {
		return err
	}
	if !bytes.Equal(operation.Encode(current), operation.Encode(expected)) {
		return fmt.Errorf("sandbox %s settings changed", id)
	}
	return nil
}

func replaceSettings(ctx context.Context, tx *sql.Tx, id string, before, after Settings) error {
	if err := matchSettings(ctx, tx, id, before); err != nil {
		return err
	}
	if err := store.RequireOne(dbgen.New(tx).ReplaceSettings(ctx, dbgen.ReplaceSettingsParams{
		SandboxID:  id,
		Generation: after.Generation,
		Settings:   operation.Encode(after),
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
