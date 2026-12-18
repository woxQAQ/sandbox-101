import type { KeyObject } from "node:crypto";

import type { Capability, EgressPublicKey, SecretBundle } from "./types.ts";

export const SEALED_BLOB_VERSION = 1;
export const CAPABILITY_TOKEN_VERSION = "v1";
export const MAX_ALLOWED_HOSTS = 256;
export const MAX_SECRET_RULES = 128;
export const MAX_SEALED_BLOB_BYTES = 256 * 1024;

/**
 * Seals bundle offline for recipient using ephemeral X25519 + HKDF-SHA256
 * (empty salt, info "silo/egress/sealed-blob/v1") + AES-256-GCM bound to
 * AAD = header || utf8(namespace), returning raw SealedBlob bytes compatible
 * with Go types.OpenSecretBundle.
 */
export function sealSecretBundleForNamespace(
  recipient: EgressPublicKey,
  namespace: string,
  bundle: SecretBundle,
): Uint8Array {
  throw new Error("unimplemented");
}

/**
 * Validates and signs an offline-verifiable Ed25519 Capability token formatted
 * as "v1.<base64url(payload)>.<base64url(signature)>".
 */
export function mintCapability(privateKey: Uint8Array | KeyObject, capability: Capability): string {
  throw new Error("unimplemented");
}
