// Package operation records the identity, progress and terminal results of Haven
// workflows. Each workflow owns its business steps and the SQLite transactions
// that persist them alongside the operation.
//
// # Admitting a request
//
// For a tenant command, use [RetryIdentity.Existing] to check the caller and
// submitted command against the scoped idempotency key. A matching retry returns
// the original operation. For a new request, bind a repository to the workflow's
// transaction with [NewInTx] and call [Repository.RecordAdmission]. This records
// the request and initial result with status pending. A background workflow
// commits its admission and first durable step together before dispatching work.
//
// # Completing an operation
//
// Once the workflow has verified its outcome, call [Finalizer.Apply] in the
// transaction that records the business changes. A synchronous command such as
// renew can do this in its admission transaction. Choose [Succeed] to keep the
// accumulated result, [SucceedWithResult] to supply the final result, or [Fail]
// to record a failure and its partial result.
//
// Apply writes all supplied terminal transitions before freezing eligible
// business views in argument order. For example, a release can fail the
// operation it supersedes and succeed itself in a single call. The workflow
// commits after all writes succeed and rolls back the transaction on error.
//
// # Reading the result
//
// [Monitor.Get] reads the current operation state and [Monitor.Wait] waits for
// completion. For an operation with a published result, [LoadTerminalView]
// returns the verified business view frozen at completion, even if the sandbox
// or checkpoint has since changed. Callers must establish read authority before
// loading that view by operation ID.
package operation
