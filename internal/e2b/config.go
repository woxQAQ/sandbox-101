// Package e2b implements Silo's optional host-side E2B protocol adapter
// (Control REST, envd ConnectRPC/REST, and user-port reverse proxy).
package e2b

import (
	"fmt"
	"strings"

	"github.com/woxQAQ/silo/types"
)

const (
	// DefaultEnvdPort is the virtual envd data-plane port used by E2B SDKs.
	DefaultEnvdPort = 49983
	// ReportedEnvdVersion advertises support for X-Access-Token, StreamInput, and CloseStdin (>=0.5.2),
	// while keeping multipart/form-data uploads (<0.5.7).
	ReportedEnvdVersion = "0.5.2"
	// DefaultClientID is returned in E2B sandbox responses for SDK compatibility.
	DefaultClientID = "silo"
)

// TemplateMapping maps a short E2B template alias (e.g. "base") onto either a
// Silo template ID or an image + shape pair.
type TemplateMapping struct {
	Alias      string      `json:"alias" yaml:"alias" mapstructure:"alias"`
	Image      string      `json:"image,omitempty" yaml:"image,omitempty" mapstructure:"image"`
	Shape      types.Shape `json:"shape" yaml:"shape" mapstructure:"shape"`
	TemplateID string      `json:"template_id,omitempty" yaml:"template_id,omitempty" mapstructure:"template_id"`
}

// Config configures the optional host-side E2B compatibility adapter.
type Config struct {
	Listen             string
	Domain             string
	AllowImageRefs     bool
	AllowPublicPorts   bool
	DefaultShape       types.Shape
	DefaultPolicy      types.Policy
	Templates          []TemplateMapping
	MaxActiveProcesses int
}

// ClaimTarget is the resolved Silo provisioning target for an E2B templateID.
type ClaimTarget struct {
	TemplateID string
	Image      string
	Shape      *types.Shape
	Alias      string
}

// Validate checks E2B adapter configuration invariants.
func (c Config) Validate() error {
	if c.Listen == "" {
		return nil
	}
	if err := validatePolicyMode(c.DefaultPolicy); err != nil {
		return err
	}
	seen := make(map[string]struct{}, len(c.Templates))
	for _, entry := range c.Templates {
		alias := strings.TrimSpace(entry.Alias)
		if alias == "" {
			return fmt.Errorf("e2b template mapping requires non-empty alias")
		}
		if _, dup := seen[alias]; dup {
			return fmt.Errorf("duplicate e2b template alias %q", alias)
		}
		seen[alias] = struct{}{}
		hasTpl := entry.TemplateID != ""
		hasImg := entry.Image != ""
		if hasTpl == hasImg {
			return fmt.Errorf("e2b template %q must set exactly one of image or template_id", alias)
		}
		if hasTpl && !strings.HasPrefix(entry.TemplateID, "tpl-") {
			return fmt.Errorf("e2b template %q template_id must start with tpl-", alias)
		}
		if hasImg && !validShape(entry.Shape) {
			return fmt.Errorf("e2b template %q requires positive vcpus, memory_mib, and disk_mib", alias)
		}
	}
	if c.AllowImageRefs && !validShape(c.DefaultShape) {
		return fmt.Errorf("e2b-allow-image-refs requires positive e2b-default-shape")
	}
	return nil
}

func validatePolicyMode(policy types.Policy) error {
	switch policy.Mode {
	case "", types.PolicyModeNone, types.PolicyModeProxy, types.PolicyModeDirect:
		return nil
	default:
		return fmt.Errorf("invalid e2b default policy mode %q", policy.Mode)
	}
}

func validShape(s types.Shape) bool {
	return s.VCPUs >= 1 && s.MemoryMiB >= 1 && s.DiskMiB >= 1
}

// ResolveTemplate maps an E2B templateID to a deterministic Silo claim target.
func (c Config) ResolveTemplate(templateID string) (ClaimTarget, bool) {
	id := strings.TrimSpace(templateID)
	if id == "" {
		id = "base"
	}
	if strings.HasPrefix(id, "tpl-") {
		return ClaimTarget{
			TemplateID: id,
		}, true
	}
	for _, entry := range c.Templates {
		if entry.Alias == id {
			if entry.TemplateID != "" {
				return ClaimTarget{
					TemplateID: entry.TemplateID,
					Alias:      entry.Alias,
				}, true
			}
			shape := entry.Shape
			return ClaimTarget{
				Image: entry.Image,
				Shape: &shape,
				Alias: entry.Alias,
			}, true
		}
	}
	if c.AllowImageRefs && validShape(c.DefaultShape) {
		shape := c.DefaultShape
		return ClaimTarget{
			Image: id,
			Shape: &shape,
		}, true
	}
	return ClaimTarget{}, false
}

func (c Config) effectiveDefaultPolicy() types.Policy {
	if c.DefaultPolicy.Mode == "" {
		return types.Policy{
			Mode: types.PolicyModeNone,
		}
	}
	return c.DefaultPolicy
}

func (c Config) maxProcessesPerSandbox() int {
	if c.MaxActiveProcesses > 0 {
		return c.MaxActiveProcesses
	}
	return 16
}
