export type PolicyMode = "none" | "proxy" | "direct";
export type OnExpireMode = "kill" | "pause";
export type ProvisionSource = "cold" | "clone" | "warm" | "fork";

export interface Shape {
  vcpus: number;
  memory_mib: number;
  disk_mib: number;
}

export interface Policy {
  mode: PolicyMode | string;
  allowed_hosts?: string[];
  allowed_cidrs?: string[];
  max_connections?: number;
}

export interface Tenant {
  id: string;
  token?: string;
  max_sandboxes: number;
  max_storage_mib: number;
}

export interface Template {
  id: string;
  tenant_id: string;
  image: string;
  shape: Shape;
  expires_at?: string;
  created_at: string;
}

export interface Checkpoint {
  id: string;
  tenant_id: string;
  sandbox_id: string;
  image: string;
  shape: Shape;
  expires_at?: string;
  created_at: string;
}

export interface Sandbox {
  id: string;
  tenant_id: string;
  state: string;
  vm_id?: string;
  instance?: string;
  image: string;
  provision_source?: ProvisionSource | string;
  shape: Shape;
  deadline: string;
  paused_until: string;
  ttl_seconds: number;
  on_expire: OnExpireMode | string;
  auto_renew: boolean;
  metadata?: Record<string, string>;
  policy: Policy;
  config_revision: number;
  fenced?: boolean;
  quarantine_reason?: string;
  creation_epoch: string;
  last_error?: string;
  created_at: string;
}

export interface SandboxDelivery {
  sandbox: Sandbox;
  token?: string;
}

export interface ForkDelivery {
  sandboxes: Sandbox[];
  tokens?: Record<string, string>;
}

export interface CredentialInput {
  value: string;
  hosts: string[];
  header: string;
  placeholder?: string;
}

export interface CredentialsVersion {
  version: string;
}

export interface PreviewLink {
  url: string;
}

export interface CreateTemplateRequest {
  image: string;
  shape: Shape;
  warmup?: string;
  ttl_seconds?: number;
}

export interface ClaimSandboxRequest {
  image?: string;
  shape?: Shape;
  template_id?: string;
  ttl_seconds?: number;
  on_expire?: OnExpireMode;
  auto_renew?: boolean;
  env?: Record<string, string>;
  metadata?: Record<string, string>;
  policy: Policy;
  credentials_version?: string;
}

export interface ClaimCheckpointRequest {
  shape?: Shape;
  ttl_seconds?: number;
  on_expire?: OnExpireMode;
  auto_renew?: boolean;
  env?: Record<string, string>;
  metadata?: Record<string, string>;
  policy?: Policy;
  credentials_version?: string;
}

export interface ConfigureSandboxRequest {
  env?: Record<string, string>;
  policy: Policy;
  credentials_version?: string;
}

export interface ForkRequest {
  count?: number;
  ttl_seconds?: number;
  on_expire?: OnExpireMode;
  auto_renew?: boolean;
  env?: Record<string, string>;
  metadata?: Record<string, string>;
  policy?: Policy;
  credentials_version?: string;
}

export interface ExecChunk {
  stream: string;
  data: Uint8Array;
  sequence: number;
  processId: string;
}

export interface ExecResult {
  exitCode: number;
  stdout: Uint8Array;
  stderr: Uint8Array;
  processId: string;
}

export interface FileStat {
  path: string;
  size: bigint;
  mode: number;
  uid: number;
  gid: number;
  mtimeSeconds: number;
  directory: boolean;
  symlink: boolean;
}
