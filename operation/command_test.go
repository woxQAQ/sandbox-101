package operation_test

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/types"
)

func TestIntentFreezesThePublicCommandFields(t *testing.T) {
	command := frozenFields(types.Command{})
	intent := frozenFields(operation.Intent{})
	delete(intent, "observed_generation")
	if !reflect.DeepEqual(command, intent) {
		t.Fatalf("Intent must freeze exactly the public command fields:\ncommand: %v\nintent:  %v", command, intent)
	}
}

// frozenFields maps a struct's JSON keys to their Go types. Both sides of the
// comparison are read from the declarations, so a new public field fails here
// instead of silently dropping out of the frozen document.
func frozenFields(value any) map[string]reflect.Type {
	structType := reflect.TypeOf(value)
	fields := make(map[string]reflect.Type, structType.NumField())
	for field := range structType.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name == "" || name == "-" {
			continue
		}
		fields[name] = field.Type
	}
	return fields
}

func TestAcceptedCommandReproducesTheFrozenCommand(t *testing.T) {
	host := false
	submitted := fullCommand()
	submitted.Env = map[string]types.EnvVar{
		"PLAIN": {
			Value: "visible",
		},
		"HOSTED": {
			Value: "",
			Guest: &host,
			Inject: &types.Injection{
				Hosts: []string{
					"api.example",
				},
				Header: "authorization",
			},
		},
	}
	frozen := operation.NewIntent(submitted)
	published, err := operation.AcceptedCommand(operation.Request{
		Action:  frozen.Action,
		Command: &frozen,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(submitted, published) {
		t.Fatalf("published command %+v differs from the submitted command %+v", published, submitted)
	}
}

func fullCommand() types.Command {
	return types.Command{
		Action:       "claim",
		SandboxID:    "sbx-1",
		CheckpointID: "ckpt-1",
		Image:        "sha256:1",
		Shape: types.Shape{
			VCPUs:     2,
			MemoryMiB: 512,
			DiskMiB:   1024,
		},
		SnapshotID:    "snap-1",
		Warmup:        "true",
		TTLSeconds:    300,
		OnExpire:      "pause",
		AutoRenew:     true,
		LeaseDeadline: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		Policy: types.Policy{
			Mode: "proxy",
			AllowedHosts: []string{
				"api.example",
			},
			AllowedCIDRs: []string{
				"10.0.0.0/8",
			},
			MaxConnections: 8,
		},
		Count:              2,
		CredentialsVersion: "cred-1",
	}
}

func TestAcceptedCommandPublishesTheClientCheckpointSpelling(t *testing.T) {
	frozen := operation.Intent{
		Action:       "checkpoint_delete",
		CheckpointID: "ckpt-1",
	}
	published, err := operation.AcceptedCommand(operation.Request{
		Command: &frozen,
	})
	if err != nil {
		t.Fatal(err)
	}
	if published.Action != "delete_checkpoint" || published.CheckpointID != "ckpt-1" {
		t.Fatalf("checkpoint deletion published as %+v", published)
	}
	if _, err := operation.AcceptedCommand(operation.Request{}); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("missing accepted command returned %v, want manual recovery", err)
	}
}
