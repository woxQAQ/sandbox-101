package core

import (
	"context"

	"github.com/woxQAQ/silo/types"
)

// ImportImage coalesces concurrent imports for the same source/digest, rejects
// new imports while Draining (Unavailable), verifies HostArch compatibility
// (Incompatible on mismatch), reserves and reconciles hard disk capacity, and
// commits a ready node-public Image.
func (s *Service) ImportImage(ctx context.Context, req types.ImportImageRequest) (types.Image, error) {
	panic("unimplemented")
}

// GetImage returns a node-public Image by digest or NotFound.
func (s *Service) GetImage(ctx context.Context, digest string) (types.Image, error) {
	panic("unimplemented")
}

// ListImages lists node-public Images.
func (s *Service) ListImages(ctx context.Context, req types.ListImagesRequest) (types.ListImagesResponse, error) {
	panic("unimplemented")
}

// DeleteImage marks an unreferenced node-public Image deleting (Conflict when
// referenced by non-destroyed Sandboxes or unremoved Snapshots), atomically
// invalidates its Standby Cache instances to releasing, and reclaims storage
// immediately once zero unreleased instances remain.
func (s *Service) DeleteImage(ctx context.Context, req types.DeleteImageRequest) error {
	panic("unimplemented")
}

// ReclaimDeletingSources physically deletes storage artifacts and store records
// for all deleting Images and Snapshots whose associated Instances have all
// reached released state, returning disk quota to the hard capacity ledger only
// after physical removal succeeds.
func (s *Service) ReclaimDeletingSources(ctx context.Context) error {
	panic("unimplemented")
}
