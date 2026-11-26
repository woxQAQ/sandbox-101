package operation

import (
	"reflect"
	"slices"
)

// equal follows the command contract for omitted environment and policy lists.
func (c Intent) equal(other Intent) bool {
	if !c.LeaseDeadline.Equal(other.LeaseDeadline) || !slices.Equal(c.Policy.AllowedHosts, other.Policy.AllowedHosts) || !slices.Equal(c.Policy.AllowedCIDRs, other.Policy.AllowedCIDRs) {
		return false
	}
	c.LeaseDeadline = other.LeaseDeadline
	c.Policy.AllowedHosts = nil
	other.Policy.AllowedHosts = nil
	c.Policy.AllowedCIDRs = nil
	other.Policy.AllowedCIDRs = nil
	if len(c.Env) == 0 {
		c.Env = nil
	}
	if len(other.Env) == 0 {
		other.Env = nil
	}
	return reflect.DeepEqual(c, other)
}
