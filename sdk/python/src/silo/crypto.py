from __future__ import annotations

from .types import Capability, EgressPublicKey, SecretBundle

SEALED_BLOB_VERSION = 1
CAPABILITY_TOKEN_VERSION = "v1"
MAX_ALLOWED_HOSTS = 256
MAX_SECRET_RULES = 128
MAX_SEALED_BLOB_BYTES = 256 * 1024


def seal_secret_bundle_for_namespace(
    recipient: EgressPublicKey,
    namespace: str,
    bundle: SecretBundle,
) -> bytes:
    """Seal bundle offline using X25519 + HKDF-SHA256 + AES-256-GCM bound to AAD = utf8(namespace)."""
    raise NotImplementedError("unimplemented")


def mint_capability(private_key: bytes, capability: Capability) -> str:
    """Validate and sign an offline-verifiable Ed25519 Capability token."""
    raise NotImplementedError("unimplemented")
