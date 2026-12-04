package sandbox

import (
	"time"

	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/supply"
)

// newSandboxBirth freezes the image and shape a sandbox was created from,
// independently of the VM generation and warm pool age that served it.
func newSandboxBirth(spec supply.ProvisionSpec, source string) ownership.SandboxBirth {
	return ownership.SandboxBirth{
		Image:           spec.Image,
		Shape:           spec.Shape,
		Epoch:           workflow.NewID("epoch-"),
		CreatedAt:       time.Now().UTC(),
		ProvisionSource: source,
	}
}
