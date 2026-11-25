// Package node exposes node status and controls admission draining.
package node

import (
	"github.com/woxQAQ/haven/authorization"
	"github.com/woxQAQ/haven/execution"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/types"
)

type Metadata interface {
	// ManualRecovery reports whether the store was opened in the operator
	// acknowledged backup-rollback mode.
	ManualRecovery() bool
}

type Service struct {
	metadata     Metadata
	availability *execution.Availability
}

func New(metadata Metadata, availability *execution.Availability) *Service {
	return &Service{
		metadata:     metadata,
		availability: availability,
	}
}

// ReadNodeStatus reads metadata under the caller's existing store custody.
func ReadNodeStatus(metadata Metadata) types.NodeStatus {
	return types.NodeStatus{
		RecoveryReviewed: metadata.ManualRecovery(),
	}
}

func (s *Service) Status(principal authorization.Principal) (types.NodeStatus, error) {
	if !principal.Root || principal.SandboxID != "" {
		return types.NodeStatus{}, errs.ErrForbidden
	}
	status := ReadNodeStatus(s.metadata)
	status.Draining = s.availability.IsDraining()
	return status, nil
}

func (s *Service) Drain(principal authorization.Principal) error {
	if !principal.Root || principal.SandboxID != "" {
		return errs.ErrForbidden
	}
	s.availability.Drain()
	return nil
}
