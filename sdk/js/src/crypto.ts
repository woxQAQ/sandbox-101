import {
  createCipheriv,
  createPrivateKey,
  createPublicKey,
  diffieHellman,
  generateKeyPairSync,
  hkdfSync,
  KeyObject,
  randomBytes,
  sign,
} from "node:crypto";
import { isIP } from "node:net";

import type { Action, Capability, EgressPublicKey, SecretBundle, SecretRule } from "./types.ts";

export const SEALED_BLOB_VERSION = 1;
export const CAPABILITY_TOKEN_VERSION = "v1";
export const MAX_ALLOWED_HOSTS = 256;
export const MAX_SECRET_RULES = 128;
export const MAX_SEALED_BLOB_BYTES = 256 * 1024;

const actions = new Set<Action>([
  "sandbox:create", "sandbox:read", "sandbox:fork", "sandbox:renew", "sandbox:set_egress",
  "sandbox:capture", "sandbox:pause", "sandbox:resume", "sandbox:destroy", "snapshot:read",
  "snapshot:delete", "session:open", "port:open",
]);
const blockedHeaders = new Set([
  "host", "content-length", "transfer-encoding", "connection", "keep-alive", "proxy-authenticate",
  "proxy-authorization", "proxy-connection", "te", "trailer", "upgrade",
]);

// Go re-marshals claims and requires byte equality, including HTML escaping.
function goJSON(value: object): Buffer {
  return Buffer.from(JSON.stringify(value).replace(/[<>&\u2028\u2029]/g,
    c => `\\u${c.charCodeAt(0).toString(16).padStart(4, "0")}`));
}

function validateID(value: string): void {
  if (typeof value !== "string" || !value || /^\p{White_Space}|\p{White_Space}$|[\0\r\n\t\p{Cs}]/u.test(value)) {
    throw new Error("invalid identifier");
  }
}

function safeValue(value: string): boolean {
  return typeof value === "string" && /\P{White_Space}/u.test(value) && !/[\p{Cc}\p{Cs}]/u.test(value);
}

function validatedRule({ host, kind, header = "", placeholder = "", value }: SecretRule): SecretRule {
  if (typeof host !== "string" || host.length > 253 || isIP(host) ||
      !host.split(".").every(label => /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(label))) {
    throw new Error("invalid exact hostname");
  }
  if (!safeValue(value)) throw new Error("invalid credential value");
  if (kind === "header" && placeholder === "") {
    if (typeof header !== "string" || !/^[a-zA-Z0-9!#$%&'*+.^_`|~-]+$/.test(header) ||
        blockedHeaders.has(header.toLowerCase())) {
      throw new Error("invalid injection header");
    }
    return { host, kind, header, value };
  }
  if (kind !== "placeholder" || header !== "" || !safeValue(placeholder)) {
    throw new Error("invalid injection rule");
  }
  return { host, kind, placeholder, value };
}

function recipientKey(encoded: string): KeyObject {
  if (typeof encoded !== "string" || encoded.length !== 44) throw new Error("invalid X25519 key");
  const raw = Buffer.from(encoded, "base64");
  if (raw.length !== 32 || raw.toString("base64") !== encoded) throw new Error("invalid X25519 key");
  return createPublicKey({ format: "jwk", key: { kty: "OKP", crv: "X25519", x: raw.toString("base64url") } });
}

/** Seal with ephemeral X25519, HKDF-SHA256 and AES-256-GCM over header || utf8(namespace) as AAD. */
export function sealSecretBundleForNamespace(
  recipient: EgressPublicKey,
  namespace: string,
  bundle: SecretBundle,
): Uint8Array {
  validateID(namespace);
  validateID(recipient.key_id);
  const kid = Buffer.from(recipient.key_id);
  if (kid.length > 255 || !Array.isArray(bundle.rules) || !bundle.rules.length || bundle.rules.length > MAX_SECRET_RULES) {
    throw new Error("invalid sealed bundle parameters");
  }
  const peer = recipientKey(recipient.key);
  const ephemeral = generateKeyPairSync("x25519");
  const header = Buffer.concat([
    Buffer.from([SEALED_BLOB_VERSION, kid.length]), kid,
    Buffer.from(ephemeral.publicKey.export({ format: "jwk" }).x!, "base64url"),
  ]);
  const nonce = randomBytes(12);
  const plain = goJSON({ rules: Array.from(bundle.rules, validatedRule) });
  try {
    if (header.length + nonce.length + plain.length + 16 > MAX_SEALED_BLOB_BYTES) {
      throw new Error("sealed bundle too large");
    }
    const secret = diffieHellman({ privateKey: ephemeral.privateKey, publicKey: peer });
    const key = Buffer.from(hkdfSync("sha256", secret, "", "silo/egress/sealed-blob/v1", 32));
    secret.fill(0);
    const cipher = createCipheriv("aes-256-gcm", key, nonce);
    key.fill(0);
    cipher.setAAD(Buffer.concat([header, Buffer.from(namespace)]));
    return Buffer.concat([header, nonce, cipher.update(plain), cipher.final(), cipher.getAuthTag()]);
  } finally {
    plain.fill(0);
  }
}

function expiration(value: string): string {
  const match = typeof value === "string" && /^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/.exec(value);
  if (!match) throw new Error("invalid expiration");
  const [, stamp = "", digits = "", zone = ""] = match;
  // Date.parse rolls invalid days into the following month and truncates sub-ms precision.
  const utc = new Date(stamp + "Z");
  if (!Number.isFinite(utc.getTime()) || utc.toISOString().slice(0, 19) !== stamp) {
    throw new Error("invalid expiration");
  }
  const wholeSecondMs = Date.parse(stamp + zone);
  if (!Number.isFinite(wholeSecondMs) || (wholeSecondMs - Date.now()) * 1e6 + Number(digits.padEnd(9, "0")) <= 0) {
    throw new Error("expired capability");
  }
  const fraction = digits.replace(/0+$/, "");
  return stamp + (fraction ? "." + fraction : "") + (zone.slice(1) === "00:00" ? "Z" : zone);
}

function signingKey(input: Uint8Array | KeyObject): KeyObject {
  if (input instanceof KeyObject) {
    if (input.type !== "private" || input.asymmetricKeyType !== "ed25519") throw new Error("expected Ed25519 private key");
    return input;
  }
  if (!(input instanceof Uint8Array) || (input.length !== 32 && input.length !== 64)) {
    throw new Error("invalid Ed25519 private key");
  }
  // RFC 8410 PKCS#8 prefix for an Ed25519 seed. Go appends the public key to the seed.
  const der = Buffer.concat([Buffer.from("302e020100300506032b657004220420", "hex"), input.subarray(0, 32)]);
  try {
    const key = createPrivateKey({ key: der, format: "der", type: "pkcs8" });
    if (input.length === 64) {
      const { x } = createPublicKey(key).export({ format: "jwk" });
      if (x !== Buffer.from(input.subarray(32)).toString("base64url")) {
        throw new Error("inconsistent Ed25519 private key");
      }
    }
    return key;
  } finally {
    der.fill(0);
  }
}

/** Sign the canonical Go capability payload as v1.<base64url(payload)>.<base64url(signature)>. */
export function mintCapability(privateKey: Uint8Array | KeyObject, capability: Capability): string {
  const { kid, ns, exp, act, sid = "", ports = [], wake = false, renew = false } = capability;
  validateID(kid);
  validateID(ns);
  if (sid !== "") validateID(sid);
  if (!Array.isArray(act) || !act.length || !Array.isArray(ports) || typeof wake !== "boolean" || typeof renew !== "boolean") {
    throw new Error("invalid capability");
  }
  const claims: Capability = { kid, ns, exp: expiration(exp), act: [...act] };
  if (claims.act.some(action => !actions.has(action))) throw new Error("invalid actions");
  if (sid) claims.sid = sid;
  if (ports.length) {
    claims.ports = [...ports];
    if (claims.ports.some(p => !Number.isInteger(p) || p < 1 || p > 65535)) throw new Error("invalid ports");
  }
  if (wake) claims.wake = true;
  if (renew) claims.renew = true;
  const body = `${CAPABILITY_TOKEN_VERSION}.${goJSON(claims).toString("base64url")}`;
  return `${body}.${sign(null, Buffer.from(body), signingKey(privateKey)).toString("base64url")}`;
}
