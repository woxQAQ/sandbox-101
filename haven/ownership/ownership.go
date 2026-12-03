// Package ownership holds the frozen value definitions shared across
// capability packages. sandbox, machine and supply each own private tables,
// so types mutually referenced by their proofs live here instead of creating
// an import between capabilities. No database, no runtime behavior.
package ownership

import (
	"time"

	"github.com/woxQAQ/haven/types"
)

// SandboxBirth records how and when a logical sandbox was created.
type SandboxBirth struct {
	Image           string      `json:"image"`
	Shape           types.Shape `json:"shape"`
	Epoch           string      `json:"creation_epoch"`
	CreatedAt       time.Time   `json:"created_at"`
	ProvisionSource string      `json:"provision_source"`
}

const StateProvisioning = "provisioning"

// SandboxRecord holds the sandbox ownership fields read from the catalog or frozen in a workflow.
type SandboxRecord struct {
	Birth           SandboxBirth  `json:"identity"`
	LastError       string        `json:"last_error,omitempty"`
	SlotAssignment  *StepInputRef `json:"slot_assignment,omitempty"`
	ID              string        `json:"id"`
	TenantID        string        `json:"tenant_id"`
	OperationID     string        `json:"operation_id"`
	VMID            string        `json:"vm_id"`
	Instance        string        `json:"instance,omitempty"`
	State           string        `json:"state"`
	SnapshotID      string        `json:"snapshot_id,omitempty"`
	SourceOperation string        `json:"source_operation"`
}

// StepInputRef identifies the frozen input of a step. The referring field determines the step kind.
type StepInputRef struct {
	OperationID string `json:"operation_id"`
	InputHash   string `json:"input_hash"`
}
