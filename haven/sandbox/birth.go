package sandbox

import (
	"time"

	"github.com/woxQAQ/haven/operation"
	"github.com/woxQAQ/haven/ownership"
	"github.com/woxQAQ/haven/supply"
)

// NewSandboxBirth freezes the image and shape a sandbox was created from,
// independently of the VM generation and warm pool age that served it.
func NewSandboxBirth(spec supply.ProvisionSpec, source string) ownership.Birth {
	return ownership.Birth{
		Image:           spec.Image,
		Shape:           spec.Shape,
		Epoch:           operation.NewID("epoch-"),
		CreatedAt:       time.Now().UTC(),
		ProvisionSource: source,
	}
}
