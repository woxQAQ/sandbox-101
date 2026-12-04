package sandbox

import (
	"time"

	"github.com/woxQAQ/haven/internal/workflow"
)

// NewSandboxBirth freezes the image and shape a sandbox was created from,
// independently of the VM generation and warm pool age that served it.
func NewSandboxBirth(spec ProvisionSpec, source string) SandboxBirth {
	return SandboxBirth{
		Image:           spec.Image,
		Shape:           spec.Shape,
		Epoch:           workflow.NewID("epoch-"),
		CreatedAt:       time.Now().UTC(),
		ProvisionSource: source,
	}
}
