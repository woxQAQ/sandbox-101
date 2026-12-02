package sandbox

import (
	"time"

	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/supply"
)

// newSandboxBirth freezes the image and shape a sandbox was created from,
// independently of the VM generation and warm pool age that served it.
func newSandboxBirth(spec supply.ProvisionSpec, source string) ownership.SandboxBirth {
	return ownership.SandboxBirth{
		Image:           spec.Image,
		Shape:           spec.Shape,
		Epoch:           operation.NewID("epoch-"),
		CreatedAt:       time.Now().UTC(),
		ProvisionSource: source,
	}
}
