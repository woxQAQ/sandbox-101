package operation

import (
	"fmt"
	"slices"

	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/types"
)

// delivery names the tenant object a successful operation must have handed
// over. ValidateDelivery reads this declaration instead of matching action
// strings, so an action that promises no object is as explicit as one that does.
type delivery uint8

const (
	// deliverNone covers actions whose success is the state change itself,
	// such as warm refill and checkpoint deletion.
	deliverNone delivery = iota
	// deliverSandbox covers actions that hand over exactly one sandbox.
	deliverSandbox
	// deliverForkBranches covers a fork group handing over its ordered branches.
	deliverForkBranches
	// deliverCheckpoint covers actions that publish one checkpoint.
	deliverCheckpoint
)

// commandRule declares one action of the public command vocabulary.
type commandRule struct {
	Delivery delivery
	// Submitted marks the actions callers may submit. Actions admitted only by
	// a workflow for its own child operations stay unsubmitted.
	Submitted bool
}

// commandActions declares every action a frozen public command can name. Both
// spellings of checkpoint deletion are present: clients submit and the document
// stores checkpoint_delete, while AcceptedCommand publishes delete_checkpoint.
var commandActions = map[string]commandRule{
	"claim": {
		Delivery:  deliverSandbox,
		Submitted: true,
	},
	"configure": {
		Delivery:  deliverSandbox,
		Submitted: true,
	},
	"renew": {
		Delivery:  deliverSandbox,
		Submitted: true,
	},
	"release": {
		Delivery:  deliverSandbox,
		Submitted: true,
	},
	"pause": {
		Delivery:  deliverSandbox,
		Submitted: true,
	},
	"resume": {
		Delivery:  deliverSandbox,
		Submitted: true,
	},
	"rollback": {
		Delivery:  deliverSandbox,
		Submitted: true,
	},
	"fork": {
		Delivery:  deliverForkBranches,
		Submitted: true,
	},
	"checkpoint": {
		Delivery:  deliverCheckpoint,
		Submitted: true,
	},
	"build": {
		Delivery:  deliverCheckpoint,
		Submitted: true,
	},
	"refill": {
		Delivery:  deliverNone,
		Submitted: true,
	},
	"checkpoint_delete": {
		Delivery:  deliverNone,
		Submitted: true,
	},
	"delete_checkpoint": {
		Delivery: deliverNone,
	},
	// A fork branch is the clone child a fork group admits for itself. It is
	// published as one sandbox but never submitted directly.
	"fork_branch": {
		Delivery: deliverSandbox,
	},
}

// SubmittableActions returns the actions a caller may submit, sorted, so the
// admission dispatch can prove it covers the whole public surface.
func SubmittableActions() []string {
	actions := make([]string, 0, len(commandActions))
	for action, rule := range commandActions {
		if rule.Submitted {
			actions = append(actions, action)
		}
	}
	slices.Sort(actions)
	return actions
}

// resourceActionFields declares, per physical action, the ResourceRequest fields
// that action owns. TenantID and Key follow the operation scope and are checked
// against it instead. Fields are named rather than positional so an admission
// cannot freeze a parameter that the action never reads.
var resourceActionFields = map[string][]string{
	"claim":           {"image", "shape"},
	"clone":           {"snapshot"},
	"restore":         {"sandbox", "snapshot", "instance", "stop"},
	"release":         {"sandbox"},
	"stop":            {"sandbox", "instance"},
	"snapshot":        {"sandbox", "instance"},
	"capture_cleanup": {"source", "stop"},
	"capture_discard": {"sandbox", "source", "instance", "stop"},
	"discard":         {"sandbox", "source", "instance"},
	"snapshot_delete": {"snapshot"},
	"image_cleanup":   {"source", "cache"},
	"supply_cleanup":  {"source"},
}

// values reports which parameters a resource request carries. An image cache is
// one parameter named by its builder and diff together.
func (s ResourceRequest) values() map[string]bool {
	return map[string]bool{
		"image":    s.Image != "",
		"shape":    s.Shape != (types.Shape{}),
		"sandbox":  s.SandboxID != "",
		"snapshot": s.SnapshotID != "",
		"instance": s.ExpectedInstance != "",
		"stop":     s.StopOperationID != "",
		"source":   s.SourceOperationID != "",
		"cache":    s.CacheBuilder != "" || s.CacheDiffID != "",
	}
}

// validateResource rejects a resource request that names an undeclared physical
// action or carries a parameter that action does not own. A resource admission
// without a resource document has nothing to check.
func (r Request) validateResource() error {
	if r.Resource == nil {
		return nil
	}
	owned, declared := resourceActionFields[r.Action]
	if !declared {
		return fmt.Errorf("%w: undeclared resource action %q", errs.ErrInvalid, r.Action)
	}
	for name, present := range r.Resource.values() {
		if present && !slices.Contains(owned, name) {
			return fmt.Errorf("%w: resource action %q does not carry %s", errs.ErrInvalid, r.Action, name)
		}
	}
	return nil
}

// resourceCommandPair compares the physical parameters with the public command
// that caused them. A nil check declares a pair that shares no value.
type resourceCommandPair func(ResourceRequest, Intent) error

// resourceCommandPairs declares every (physical action, public action) pair an
// admission can produce. An undeclared pair is rejected so a new pairing stays
// visible instead of freezing two documents that disagree.
var resourceCommandPairs = map[[2]string]resourceCommandPair{
	// A cold claim is served by allocating exactly the image and shape it names.
	{"claim", "claim"}: func(resource ResourceRequest, command Intent) error {
		if resource.Image != command.Image || resource.Shape != command.Shape {
			return fmt.Errorf("%w: claim resource differs from its command", errs.ErrInvalid)
		}
		return nil
	},
	// A snapshot claim is served by cloning the snapshot it names.
	{"clone", "claim"}: func(resource ResourceRequest, command Intent) error {
		if resource.SnapshotID != command.SnapshotID {
			return fmt.Errorf("%w: clone resource differs from its claim", errs.ErrInvalid)
		}
		return nil
	},
	// A fork branch clones the capture this branch made, while its command
	// carries the fork request. The two snapshot identities are unrelated, so
	// this pair deliberately compares nothing.
	{"clone", "fork_branch"}: nil,
}

// validateResourceCommand rejects a resource request caused by a public action
// that no declared pair allows, then compares the pairs that share a value.
func (r Request) validateResourceCommand() error {
	if r.Resource == nil || r.Command == nil {
		return nil
	}
	pair, declared := resourceCommandPairs[[2]string{
		r.Action,
		r.Command.Action,
	}]
	if !declared {
		return fmt.Errorf("%w: public action %q cannot be served by resource action %q", errs.ErrInvalid, r.Command.Action, r.Action)
	}
	if pair == nil {
		return nil
	}
	return pair(*r.Resource, *r.Command)
}
