package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"

	"github.com/woxQAQ/haven/internal/fsutil"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
)

// VMDeletionMember is one frozen resource version. Unpublished permits only its
// prepared private partial files, never execution or publication of those bytes.
type VMDeletionMember struct {
	Resource     loomtypes.Resource
	DiskIdentity *fsutil.FileIdentity
	Materials    *RestoreMaterials
	Unpublished  bool
	OperationID  string
}

// vmSetTopology is the one definition of a VM set's producer-owned tree. First
// inspection and receipt re-checks both derive from it so the run/version,
// disk, restore and capture path rules cannot drift apart.
type vmSetTopology struct {
	path        string
	directories map[string]bool
	files       map[string]os.FileMode
	fixed       map[string]fsutil.FileIdentity
	// required marks the fixed identities whose inode must exist. A partial
	// restore records the RAM identity at preparation, before the hardlink is
	// published, so only a copied candidate makes that node mandatory.
	required map[string]bool
}

// InspectVMSetDeletion combines only the explicitly supplied version/run plans.
// The control plane proves this is the complete owned set before calling it.
func InspectVMSetDeletion(ctx context.Context, stateRoot string, members []VMDeletionMember, captures []CaptureBoundary) (fsutil.DeletionIntent, []string, error) {
	var empty fsutil.DeletionIntent
	topology, err := planVMDeletion(stateRoot, members, captures)
	if err != nil {
		return empty, nil, err
	}
	intent, paths, err := inspectArtifactTopology(ctx, stateRoot, topology.path, ArtifactTopology{
		Directories: topology.directories,
		Files:       topology.files,
		Fixed:       topology.fixed,
	})
	if err != nil {
		return empty, nil, err
	}
	if err = verifyVMSetDeletion(topology, intent); err != nil {
		return empty, nil, err
	}
	return intent, paths, nil
}

// VerifyVMSetDeletion binds a persisted receipt to the same explicit member set
// that inspection used. An empty receipt stays acceptable because the set was
// already absent when it was recorded; physical absence is a separate check.
func VerifyVMSetDeletion(stateRoot string, intent fsutil.DeletionIntent, members []VMDeletionMember, captures []CaptureBoundary) error {
	topology, err := planVMDeletion(stateRoot, members, captures)
	if err != nil {
		return err
	}
	return verifyVMSetDeletion(topology, intent)
}

func verifyVMSetDeletion(topology vmSetTopology, intent fsutil.DeletionIntent) error {
	if intent.Format != 1 || !intent.Dir || intent.Path != topology.path {
		return fmt.Errorf("VM set deletion receipt destination changed")
	}
	if len(intent.Nodes) == 0 {
		return nil
	}
	for relative, identity := range topology.fixed {
		actual, known := intent.Nodes[relative]
		if !known {
			if !topology.required[relative] {
				continue
			}
			return fmt.Errorf("VM set deletion receipt lacks a retained identity: %s", relative)
		}
		if actual != identity {
			return fmt.Errorf("VM set deletion receipt differs from retained identity: %s", relative)
		}
	}
	for relative, identity := range intent.Nodes {
		kind, file := topology.files[relative]
		if identity.Inode == 0 || !file && !topology.directories[relative] || file && os.FileMode(identity.Mode)&os.ModeType != kind {
			return fmt.Errorf("VM set deletion receipt names an undeclared node: %s", relative)
		}
	}
	return nil
}

// planVMDeletion declares every owned name and frozen identity of the set. A
// member without a proof must not have materialized anything; the absence check
// here keeps inspection and later re-checks on the same rule.
func planVMDeletion(stateRoot string, members []VMDeletionMember, captures []CaptureBoundary) (vmSetTopology, error) {
	var empty vmSetTopology
	if len(members) == 0 {
		return empty, fmt.Errorf("empty VM deletion set")
	}
	first := members[0].Resource
	topology := vmSetTopology{
		path: first.Dir,
		directories: map[string]bool{
			".":       true,
			"capture": true,
			"runs":    true,
		},
		files: map[string]os.FileMode{
			"network.json":          0,
			"network-policy.json":   0,
			"network-removing.json": 0,
		},
		fixed:    map[string]fsutil.FileIdentity{},
		required: map[string]bool{},
	}
	addFixed := func(path string, identity fsutil.FileIdentity, present bool) error {
		if old, ok := topology.fixed[path]; ok && old != identity {
			return fmt.Errorf("conflicting deletion identities")
		}
		topology.fixed[path] = identity
		topology.required[path] = topology.required[path] || present
		return nil
	}
	seen := map[string]bool{}
	for _, member := range members {
		r := member.Resource
		if !ValidResourceID(member.OperationID, "op-") || !ValidResourceID(r.VMID, "vm-") || !ValidResourceID(r.Instance, "run-") || r.Dir != filepath.Join(stateRoot, "vms", r.VMID) || r.VMID != first.VMID || r.Dir != first.Dir || r.NetworkToken != first.NetworkToken || r.Slot != first.Slot || seen[r.Instance] || r.RunDir != filepath.Join(r.Dir, "runs", r.Instance) {
			return empty, fmt.Errorf("invalid explicit VM version set")
		}
		seen[r.Instance] = true
		run := "runs/" + r.Instance
		topology.directories[run] = true
		topology.directories[run+"/root"] = true
		topology.directories[run+"/io"] = true
		for _, name := range []string{
			"launch.json",
			"console.log",
			"process.json",
		} {
			topology.files[run+"/"+name] = 0
		}
		topology.files[run+"/io/api.sock"] = os.ModeSocket
		topology.files[run+"/io/vsock"] = os.ModeSocket
		if r.RestoreDir == "" {
			relative := "disks/" + member.OperationID + ".raw"
			if r.Disk != filepath.Join(r.Dir, relative) || member.Materials != nil {
				return empty, fmt.Errorf("cold version path mismatch")
			}
			if member.DiskIdentity == nil {
				if _, err := os.Lstat(r.Dir); !os.IsNotExist(err) {
					return empty, fmt.Errorf("existing cold candidate lacks inode proof")
				}
			} else if err := addFixed(relative, *member.DiskIdentity, true); err != nil {
				return empty, err
			}
			topology.directories["disks"] = true
			topology.files[relative] = 0
			continue
		}
		version := "versions/" + member.OperationID
		if r.RestoreDir != filepath.Join(r.Dir, version, "restore") || r.Disk != filepath.Join(r.Dir, version, "disk.raw") {
			return empty, fmt.Errorf("restored version path mismatch")
		}
		proof := member.Materials
		if proof == nil {
			if _, err := os.Lstat(filepath.Join(r.Dir, version)); !os.IsNotExist(err) {
				return empty, fmt.Errorf("existing restore candidate lacks boundary proof")
			}
			if !member.Unpublished {
				return empty, fmt.Errorf("published restore proof missing")
			}
			continue
		}
		if !reflect.DeepEqual(proof.Resource, r) || len(proof.Files) != 4 || proof.Version.Inode == 0 || proof.Restore.Inode == 0 || !member.Unpublished && !proof.Complete {
			return empty, fmt.Errorf("restore version proof incomplete")
		}
		topology.directories["versions"] = true
		topology.directories[version] = true
		topology.directories[version+"/restore"] = true
		if err := addFixed(version, proof.Version, true); err != nil {
			return empty, err
		}
		if err := addFixed(version+"/restore", proof.Restore, true); err != nil {
			return empty, err
		}
		for _, name := range RestoreFileNames() {
			relative := version + "/restore/" + name
			if name == "disk.raw" {
				relative = version + "/disk.raw"
			}
			file := proof.Files[name]
			if file.Source == "" || file.Size <= 0 || file.Candidate != "" && file.Candidate != file.Source || proof.Complete && file.Candidate == "" {
				return empty, fmt.Errorf("restore file proof inconsistent")
			}
			topology.files[relative] = 0
			if file.Candidate != "" || name == "memory-ranges" {
				if err := addFixed(relative, file.Identity, file.Candidate != ""); err != nil {
					return empty, err
				}
			}
			if member.Unpublished && !proof.Complete && name != "memory-ranges" {
				topology.files[relative+".pending"] = 0
			}
		}
	}
	for _, boundary := range captures {
		operation := filepath.Base(boundary.Path)
		if !ValidResourceID(operation, "op-") || boundary.Path != filepath.Join(first.Dir, "capture", operation) {
			return empty, fmt.Errorf("capture boundary outside VM set")
		}
		relative := "capture/" + operation
		topology.directories[relative] = true
		topology.directories[relative+"/ch"] = true
		if err := addFixed(relative, boundary.Parent, true); err != nil {
			return empty, err
		}
		for _, name := range []string{
			"config.json",
			"state.json",
			"memory-ranges",
		} {
			topology.files[relative+"/ch/"+name] = 0
		}
	}
	return topology, nil
}
