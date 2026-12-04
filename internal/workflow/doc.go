// Package workflow provides Haven's unified durable operation protocol and
// process-local execution runtime: admission gates, keyed lock domains,
// per-operation worker dispatch/waiters with durable exponential backoff,
// idempotent replay verification, and atomic terminal publication.
package workflow
