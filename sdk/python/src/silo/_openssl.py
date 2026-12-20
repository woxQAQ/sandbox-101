"""Minimal EVP bindings for the SDK's offline cryptographic operations."""

import _ssl
import ctypes as ct
from contextlib import ExitStack
from ctypes.util import find_library


def _load_crypto() -> ct.CDLL:
    # Reuse the libcrypto linked by the interpreter's TLS extension.
    try:
        lib = ct.CDLL(_ssl.__file__)
        _ = lib.EVP_PKEY_new_raw_private_key
        return lib
    except (AttributeError, OSError):
        path = find_library("crypto")
        if not path:
            raise RuntimeError("OpenSSL EVP unavailable") from None
        return ct.CDLL(path)


_lib = _load_crypto()
_ptr = ct.c_void_p
_int = ct.c_int
_size = ct.c_size_t


def _bind(name, result, *args):
    fn = getattr(_lib, name)
    fn.restype = result
    fn.argtypes = args
    return fn


_nid = _bind("OBJ_sn2nid", _int, ct.c_char_p)
_private = _bind("EVP_PKEY_new_raw_private_key", _ptr, _int, _ptr, _ptr, _size)
_public = _bind("EVP_PKEY_new_raw_public_key", _ptr, _int, _ptr, _ptr, _size)
_export = _bind("EVP_PKEY_get_raw_public_key", _int, _ptr, _ptr, ct.POINTER(_size))
_free_key = _bind("EVP_PKEY_free", None, _ptr)
_new_exchange = _bind("EVP_PKEY_CTX_new", _ptr, _ptr, _ptr)
_free_exchange = _bind("EVP_PKEY_CTX_free", None, _ptr)
_derive_init = _bind("EVP_PKEY_derive_init", _int, _ptr)
_set_peer = _bind("EVP_PKEY_derive_set_peer", _int, _ptr, _ptr)
_derive = _bind("EVP_PKEY_derive", _int, _ptr, _ptr, ct.POINTER(_size))
_new_digest = _bind("EVP_MD_CTX_new", _ptr)
_free_digest = _bind("EVP_MD_CTX_free", None, _ptr)
_sign_init = _bind("EVP_DigestSignInit", _int, _ptr, _ptr, _ptr, _ptr, _ptr)
_sign = _bind("EVP_DigestSign", _int, _ptr, _ptr, ct.POINTER(_size), _ptr, _size)
_new_cipher = _bind("EVP_CIPHER_CTX_new", _ptr)
_free_cipher = _bind("EVP_CIPHER_CTX_free", None, _ptr)
_gcm = _bind("EVP_aes_256_gcm", _ptr)
_init = _bind("EVP_EncryptInit_ex", _int, _ptr, _ptr, _ptr, _ptr, _ptr)
_update = _bind("EVP_EncryptUpdate", _int, _ptr, _ptr, ct.POINTER(_int), _ptr, _int)
_final = _bind("EVP_EncryptFinal_ex", _int, _ptr, _ptr, ct.POINTER(_int))
_ctrl = _bind("EVP_CIPHER_CTX_ctrl", _int, _ptr, _int, _int, _ptr)
_GET_TAG = 0x10  # EVP_CTRL_AEAD_GET_TAG


def _own(stack, handle, release):
    if not handle:
        raise RuntimeError("OpenSSL allocation failed")
    stack.callback(release, handle)
    return handle


def _check(status: int) -> None:
    if status != 1:
        raise RuntimeError("OpenSSL EVP operation failed")


def _public_bytes(key: int) -> bytes:
    buf = ct.create_string_buffer(32)
    size = _size(len(buf))
    _check(_export(key, buf, ct.byref(size)))
    return buf.raw


def sign_ed25519(private_key: bytes, message: bytes) -> bytes:
    if not isinstance(private_key, bytes) or len(private_key) not in (32, 64):
        raise ValueError("invalid Ed25519 private key")
    with ExitStack() as stack:
        key = _own(stack, _private(_nid(b"ED25519"), None, private_key, 32), _free_key)
        if len(private_key) == 64 and private_key[32:] != _public_bytes(key):
            raise ValueError("inconsistent Ed25519 private key")
        ctx = _own(stack, _new_digest(), _free_digest)
        _check(_sign_init(ctx, None, None, None, key))
        signature = ct.create_string_buffer(64)
        size = _size(len(signature))
        _check(_sign(ctx, signature, ct.byref(size), message, len(message)))
        return signature.raw


def exchange_x25519(seed: bytes, recipient: bytes) -> tuple[bytes, bytes]:
    if not all(isinstance(k, bytes) and len(k) == 32 for k in (seed, recipient)):
        raise ValueError("invalid X25519 key")
    with ExitStack() as stack:
        nid = _nid(b"X25519")
        key = _own(stack, _private(nid, None, seed, 32), _free_key)
        peer = _own(stack, _public(nid, None, recipient, 32), _free_key)
        ctx = _own(stack, _new_exchange(key, None), _free_exchange)
        _check(_derive_init(ctx))
        _check(_set_peer(ctx, peer))
        secret = ct.create_string_buffer(32)
        size = _size(len(secret))
        if _derive(ctx, secret, ct.byref(size)) != 1:
            raise ValueError("invalid X25519 peer")
        return _public_bytes(key), secret.raw


def encrypt_gcm(key: bytes, nonce: bytes, aad: bytes, plain: bytes) -> bytes:
    if len(key) != 32 or len(nonce) != 12 or max(len(aad), len(plain)) > 0x7FFFFFFF:
        raise ValueError("invalid AES-256-GCM input")
    with ExitStack() as stack:
        ctx = _own(stack, _new_cipher(), _free_cipher)
        _check(_init(ctx, _gcm(), None, key, nonce))
        size = _int()
        _check(_update(ctx, None, ct.byref(size), aad, len(aad)))
        out = ct.create_string_buffer(len(plain) + 16)
        _check(_update(ctx, out, ct.byref(size), plain, len(plain)))
        _check(_final(ctx, ct.byref(out, size.value), ct.byref(size)))
        _check(_ctrl(ctx, _GET_TAG, 16, ct.byref(out, len(plain))))
        return out.raw
