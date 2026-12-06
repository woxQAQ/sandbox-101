package sandbox

import (
	"context"
	"fmt"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow"
)

// CommandAdmission checks capability scope before dispatching each intent to its admission service.
type CommandAdmission struct {
	sandboxes        *Sandboxes
	lifecycle        *Lifecycle
	supply           SupplyAdmitter
	forks            *Forks
	operationMonitor *workflow.Monitor
}

func newCommandAdmission(sandboxes *Sandboxes, lifecycle *Lifecycle, supply SupplyAdmitter, forks *Forks, operations *workflow.Monitor) *CommandAdmission {
	return &CommandAdmission{
		sandboxes:        sandboxes,
		lifecycle:        lifecycle,
		supply:           supply,
		forks:            forks,
		operationMonitor: operations,
	}
}

// commandHandler admits one public action. Every admission entry point takes
// the same caller scope, idempotency key and frozen command.
type commandHandler func(context.Context, auth.Principal, string, workflow.Intent) (workflow.State, error)

// handlers binds each submittable public action to its admission entry point.
// workflow.SubmittableActions declares the same vocabulary; the two are checked
// against each other so a new action cannot be admitted by only one side.
func (sr *CommandAdmission) handlers() map[string]commandHandler {
	return map[string]commandHandler{
		"claim":             sr.sandboxes.AdmitClaim,
		"configure":         sr.sandboxes.AdmitConfigure,
		"checkpoint_delete": sr.lifecycle.AdmitCheckpointDelete,
		"refill": func(ctx context.Context, principal auth.Principal, key string, command workflow.Intent) (workflow.State, error) {
			return sr.supply.AdmitRefill(ctx, principal, key, command)
		},
		"build": func(ctx context.Context, principal auth.Principal, key string, command workflow.Intent) (workflow.State, error) {
			return sr.supply.AdmitBuild(ctx, principal, key, command)
		},
		"renew":      sr.lifecycle.AdmitRenew,
		"rollback":   sr.lifecycle.AdmitRollback,
		"fork":       sr.forks.AdmitFork,
		"resume":     sr.lifecycle.AdmitResume,
		"release":    sr.lifecycle.AdmitLifecycle,
		"checkpoint": sr.lifecycle.AdmitLifecycle,
		"pause":      sr.lifecycle.AdmitLifecycle,
	}
}

func (sr *CommandAdmission) Submit(ctx context.Context, principal auth.Principal, key string, command workflow.Intent) (workflow.State, error) {
	// A sandbox capability admits only renewal or release of its own sandbox.
	// This admission boundary covers direct service calls, not only HTTP.
	if principal.SandboxID != "" && (command.SandboxID != principal.SandboxID || (command.Action != "renew" && command.Action != "release")) {
		return workflow.State{}, fmt.Errorf("%w: not found", errs.ErrNotFound)
	}
	handler, declared := sr.handlers()[command.Action]
	if !declared {
		return workflow.State{}, fmt.Errorf("%w: unsupported sandbox action", errs.ErrInvalid)
	}
	return handler(ctx, principal, key, command)
}

func (sr *CommandAdmission) Execute(ctx context.Context, principal auth.Principal, key string, command workflow.Intent) (workflow.State, error) {
	accepted, err := sr.Submit(ctx, principal, key, command)
	if err != nil {
		return accepted, err
	}
	return sr.operationMonitor.Wait(ctx, principal, accepted.ID)
}
