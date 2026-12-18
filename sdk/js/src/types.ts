export type ImageState = "importing" | "ready" | "deleting";

export type SnapshotState = "capturing" | "ready" | "deleting";

export type SandboxState = "creating" | "running" | "paused" | "failed" | "destroyed";

export type ExpireAction = "pause" | "destroy";

export type SandboxSourceKind = "image" | "snapshot";

export type SecretInjectionKind = "header" | "placeholder";

export type Action =
  | "sandbox:create"
  | "sandbox:read"
  | "sandbox:fork"
  | "sandbox:renew"
  | "sandbox:set_egress"
  | "sandbox:capture"
  | "sandbox:pause"
  | "sandbox:resume"
  | "sandbox:destroy"
  | "snapshot:read"
  | "snapshot:delete"
  | "session:open"
  | "port:open";

/**
 * Immutable image or snapshot source. For `kind: "image"`, creation requests
 * accept either a bare single-platform `sha256:...` digest or a remote OCI
 * reference (`[host[:port]/]repo[:tag][@sha256:...]`); persisted sandboxes
 * always normalize `id` to the resolved single-platform digest.
 */
export interface SandboxSource {
  kind: SandboxSourceKind;
  id: string;
}

export interface Shape {
  vcpus: number;
  memory_mib: number;
  disk_mib: number;
}

export interface GuestConfig {
  env?: Record<string, string>;
  workdir?: string;
  user?: string;
}

export interface LifecyclePolicy {
  on_expire: ExpireAction;
  auto_renew?: boolean;
  wake_on_access?: boolean;
}

export interface Capacity {
  vcpus: number;
  memory_mib: number;
  disk_bytes: number;
}

export interface SecretRule {
  host: string;
  kind: SecretInjectionKind;
  header?: string;
  placeholder?: string;
  value: string;
}

export interface SecretBundle {
  rules: SecretRule[];
}

export interface EgressSpec {
  allowed_hosts: string[];
  /** Base64-encoded SealedBlob bytes as serialized on the wire. */
  sealed_blob?: string;
}

export interface EgressPublicKey {
  key_id: string;
  /** Base64-encoded 32-byte X25519 public key. */
  key: string;
}

/**
 * Offline-verifiable Ed25519 Capability payload scoped to a single namespace.
 * Intentionally omits Sandbox.revision so tokens stay valid across Renew,
 * SetEgress, and Pause/Resume cycles.
 */
export interface Capability {
  kid: string;
  ns: string;
  /** RFC 3339 UTC expiration timestamp. */
  exp: string;
  act: Action[];
  sid?: string;
  ports?: number[];
  wake?: boolean;
  renew?: boolean;
}

export interface Image {
  digest: string;
  state: ImageState;
  arch: string;
  default_guest: GuestConfig;
  size_bytes: number;
  created_at: string;
}

export interface Snapshot {
  id: string;
  namespace: string;
  state: SnapshotState;
  source_sandbox_id?: string;
  image_digest: string;
  shape: Shape;
  compat_fingerprint: string;
  size_bytes: number;
  created_at: string;
}

export interface Sandbox {
  id: string;
  namespace: string;
  state: SandboxState;
  revision: number;
  source: SandboxSource;
  shape: Shape;
  labels?: Record<string, string>;
  guest: GuestConfig;
  lifecycle: LifecyclePolicy;
  allowed_hosts: string[];
  expires_at: string;
  failure_reason?: string;
  created_at: string;
  updated_at: string;
}

export interface NodeStatus {
  healthy: boolean;
  draining: boolean;
  arch: string;
  compat_fingerprint: string;
  egress_public_key: EgressPublicKey;
  total_capacity: Capacity;
  available_capacity: Capacity;
  stuck_releasing_count?: number;
}

export interface CreateSandboxRequest {
  source: SandboxSource;
  shape: Shape;
  labels?: Record<string, string>;
  guest?: GuestConfig;
  lifecycle: LifecyclePolicy;
  egress?: EgressSpec;
  ttl_seconds: number;
}

export interface ForkSandboxRequest {
  parent_sandbox_id: string;
  ttl_seconds: number;
  labels?: Record<string, string>;
  guest?: GuestConfig | null;
  lifecycle?: LifecyclePolicy | null;
  egress?: EgressSpec | null;
}

export interface RenewSandboxRequest {
  sandbox_id: string;
  ttl_seconds: number;
  expected_revision?: number;
}

export interface SetEgressRequest {
  sandbox_id: string;
  egress: EgressSpec;
  expected_revision?: number;
}

export interface CaptureSnapshotRequest {
  sandbox_id: string;
}

export interface PauseSandboxRequest {
  sandbox_id: string;
  expected_revision?: number;
}

export interface ResumeSandboxRequest {
  sandbox_id: string;
  expected_revision?: number;
}

export interface DestroySandboxRequest {
  sandbox_id: string;
  expected_revision?: number;
}

export interface ListSandboxesRequest {
  labels?: Record<string, string>;
  states?: SandboxState[];
  limit?: number;
  cursor?: string;
}

export interface ListSandboxesResponse {
  sandboxes: Sandbox[];
  next_cursor?: string;
}

export interface ListSnapshotsRequest {
  source_sandbox_id?: string;
  states?: SnapshotState[];
  limit?: number;
  cursor?: string;
}

export interface ListSnapshotsResponse {
  snapshots: Snapshot[];
  next_cursor?: string;
}

export interface DeleteSnapshotRequest {
  snapshot_id: string;
}

/**
 * Local OCI layout/archive (`.tar`, `.tar.gz`, `.tar.zst`) or remote OCI
 * reference import request sent over the local admin UDS.
 */
export interface ImportImageRequest {
  reference: string;
  digest?: string;
}

export interface ListImagesRequest {
  states?: ImageState[];
  limit?: number;
  cursor?: string;
}

export interface ListImagesResponse {
  images: Image[];
  next_cursor?: string;
}

export interface DeleteImageRequest {
  digest: string;
}

export interface SetDrainingRequest {
  draining: boolean;
}

export interface CallOptions {
  idempotencyKey?: string;
  requestId?: string;
  signal?: AbortSignal;
}

export interface WorkloadInfoResponse {
  protocol: number;
  portal: string;
  sandbox_id: string;
  active: boolean;
  processes: number;
  in_flight: number;
  quiesced: boolean;
}

export interface ExecRequest {
  command: string;
  argv?: string[];
  env?: Record<string, string>;
  cwd?: string;
  user?: string;
  session_id?: string;
  detach?: boolean;
  timeout_ms?: number;
}

export interface ExecResult {
  processId: string;
  exitCode: number;
  stdout: Uint8Array;
  stderr: Uint8Array;
  timedOut: boolean;
}

export interface PTYOpenRequest {
  command: string;
  argv?: string[];
  env?: Record<string, string>;
  cwd?: string;
  user?: string;
  cols?: number;
  rows?: number;
}

export interface PTYResizeRequest {
  process_id: string;
  cols: number;
  rows: number;
}

export interface ProcKillRequest {
  process_id: string;
  signal?: number;
}

export interface ProcLogsRequest {
  process_id: string;
}

export interface ProcAttachRequest {
  process_id: string;
}

export interface SessionCreateRequest {
  env?: Record<string, string>;
  cwd?: string;
  user?: string;
}

export interface SessionRemoveRequest {
  session_id: string;
}

export interface FSReadRequest {
  path: string;
  offset?: number;
  length?: number;
}

export interface FSWriteRequest {
  path: string;
  mode?: number;
}

export interface FSPathRequest {
  path: string;
}

export interface FSRmRequest {
  path: string;
  recursive: boolean;
}

export interface FSRenameRequest {
  path: string;
  destination: string;
}

export interface CancelRequest {
  process_id: string;
}

export interface FileEntry {
  name: string;
  path: string;
  isDir: boolean;
  size: number;
  mode: number;
  modTime: string;
}
