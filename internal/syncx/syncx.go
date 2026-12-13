// Package syncx provides Silo's process-wide synchronization primitives:
// keyed locks, shutdown lifetime barriers, and operator admission drain gates.
package syncx

import "errors"

// Domain errors describing admission gate and shutdown barrier states.
var (
	ErrClosing  = errors.New("daemon is closing")
	ErrDraining = errors.New("node is draining")
)
