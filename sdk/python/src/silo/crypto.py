from __future__ import annotations

import base64
import hmac
import ipaddress
import json
import os
import re
import time
from datetime import datetime

from . import _openssl
from .types import Action, Capability, EgressPublicKey, SecretBundle, SecretRule

SEALED_BLOB_VERSION = 1
CAPABILITY_TOKEN_VERSION = "v1"
MAX_ALLOWED_HOSTS = 256
MAX_SECRET_RULES = 128
MAX_SEALED_BLOB_BYTES = 256 * 1024

_BLOCKED_HEADERS = {
    "host",
    "content-length",
    "transfer-encoding",
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "upgrade",
}
_ACTIONS = frozenset(Action)
# Go's encoding/json escapes these even inside UTF-8 strings. Verification
# compares the signed payload with a fresh marshal byte for byte.
_ESCAPES = str.maketrans({c: f"\\u{ord(c):04x}" for c in "<>&\u2028\u2029"})


def _json(obj: object) -> bytes:
    return (
        json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
        .translate(_ESCAPES)
        .encode()
    )


def _identifier(value: str) -> bytes:
    # Python's str.strip additionally treats U+001C..U+001F as whitespace.
    if (
        not isinstance(value, str)
        or not value
        or re.search(
            r"[\x00\r\n\t\ud800-\udfff]|^[^\S\x1c-\x1f]|[^\S\x1c-\x1f]$", value
        )
    ):
        raise ValueError("invalid identifier")
    return value.encode()


def _safe_value(value: str) -> bool:
    return (
        isinstance(value, str)
        and bool(value.strip())
        and not re.search(r"[\x00-\x1f\x7f-\x9f\ud800-\udfff]", value)
    )


def _rule(rule: SecretRule) -> dict[str, str]:
    host = rule.host
    if (
        not isinstance(host, str)
        or len(host) > 253
        or not all(
            re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
            for label in host.split(".")
        )
    ):
        raise ValueError("invalid exact hostname")
    try:
        ipaddress.IPv4Address(host)
    except ipaddress.AddressValueError:
        pass
    else:
        raise ValueError("IP address as hostname")
    if not _safe_value(rule.value):
        raise ValueError("invalid credential value")
    if rule.kind == "header" and rule.placeholder == "":
        if (
            not isinstance(rule.header, str)
            or not re.fullmatch(r"[a-zA-Z0-9!#$%&'*+.^_`|~-]+", rule.header)
            or rule.header.lower() in _BLOCKED_HEADERS
        ):
            raise ValueError("invalid injection header")
    elif (
        rule.kind != "placeholder"
        or rule.header != ""
        or not _safe_value(rule.placeholder)
    ):
        raise ValueError("invalid injection rule")
    return {
        "host": host,
        "kind": rule.kind,
        rule.kind: rule.header or rule.placeholder,
        "value": rule.value,
    }


def seal_secret_bundle_for_namespace(
    recipient: EgressPublicKey,
    namespace: str,
    bundle: SecretBundle,
) -> bytes:
    """Seal bundle for an exact namespace using a fresh ephemeral X25519 key."""
    aad = _identifier(namespace)
    kid = _identifier(recipient.key_id)
    if (
        len(kid) > 255
        or not isinstance(bundle.rules, list)
        or not 1 <= len(bundle.rules) <= MAX_SECRET_RULES
    ):
        raise ValueError("invalid sealed bundle parameters")
    plain = _json({"rules": [_rule(rule) for rule in bundle.rules]})
    prefix = bytes([SEALED_BLOB_VERSION, len(kid)]) + kid
    if len(prefix) + 32 + 12 + len(plain) + 16 > MAX_SEALED_BLOB_BYTES:
        raise ValueError("sealed bundle too large")
    public, secret = _openssl.exchange_x25519(os.urandom(32), recipient.key)
    # HKDF-SHA256 with empty salt needs exactly one expansion block.
    prk = hmac.digest(b"", secret, "sha256")
    key = hmac.digest(prk, b"silo/egress/sealed-blob/v1\x01", "sha256")
    header = prefix + public
    nonce = os.urandom(12)
    return header + nonce + _openssl.encrypt_gcm(key, nonce, header + aad, plain)


def _expiration(value: str) -> str:
    match = re.fullmatch(
        r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)",
        value,
        re.ASCII,
    )
    if not match:
        raise ValueError("invalid expiration")
    stamp, fraction, zone = match.groups("")
    seconds = int(datetime.fromisoformat(stamp + zone).timestamp())
    if seconds * 10**9 + int(fraction.ljust(9, "0")) <= time.time_ns():
        raise ValueError("expired capability")
    fraction = fraction.rstrip("0")
    return (
        stamp
        + ("." + fraction if fraction else "")
        + ("Z" if zone in ("+00:00", "-00:00") else zone)
    )


def _base64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def mint_capability(private_key: bytes, capability: Capability) -> str:
    """Sign with an Ed25519 seed or Go's 64-byte seed and public key pair."""
    cap = capability
    _identifier(cap.kid)
    _identifier(cap.ns)
    if (
        not isinstance(cap.act, list)
        or not cap.act
        or any(not isinstance(a, str) or a not in _ACTIONS for a in cap.act)
    ):
        raise ValueError("invalid actions")
    if not isinstance(cap.ports, list) or any(
        type(p) is not int or not 1 <= p <= 65535 for p in cap.ports
    ):
        raise ValueError("invalid ports")
    if not isinstance(cap.wake, bool) or not isinstance(cap.renew, bool):
        raise TypeError("invalid capability flags")
    claims: dict[str, object] = {
        "kid": cap.kid,
        "ns": cap.ns,
        "exp": _expiration(cap.exp),
        "act": cap.act,
    }
    if cap.sid != "":
        _identifier(cap.sid)
        claims["sid"] = cap.sid
    if cap.ports:
        claims["ports"] = cap.ports
    if cap.wake:
        claims["wake"] = True
    if cap.renew:
        claims["renew"] = True
    body = CAPABILITY_TOKEN_VERSION + "." + _base64url(_json(claims))
    return body + "." + _base64url(_openssl.sign_ed25519(private_key, body.encode()))
