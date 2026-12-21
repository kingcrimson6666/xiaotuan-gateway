"""Android account enrollment. Host registration stays behind a local adapter.

The host supplies a registration callback, endpoint and enrollment signer.
Only that callback can change a device directory, VPN peer or service state.
"""

import base64
import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from hashlib import sha256
from ipaddress import IPv4Address
from uuid import UUID

from cryptography import x509
from cryptography.exceptions import InvalidSignature, UnsupportedAlgorithm
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec


def _decode(text: str) -> bytes:
    if not isinstance(text, str):
        raise TypeError("expected base64")
    data = base64.b64decode(text, validate=True)
    if _b64(data) != text:
        raise ValueError("noncanonical base64")
    return data


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _object(pairs: list) -> dict:
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate field")
    return obj


@dataclass(frozen=True)
class Request:
    digest: str
    public_key: bytes
    peer: str

    @property
    def device(self) -> str:
        return "android-" + self.digest[:12]


def verify_request(raw: bytes) -> Request:
    """Validate proof of possession before the host can see a registration."""
    if not 0 < len(raw) <= 4608:
        raise ValueError("invalid request length")
    outer = json.loads(raw.decode("utf-8"), object_pairs_hook=_object)
    if not isinstance(outer, dict) or set(outer) != {"request", "proof"}:
        raise ValueError("unexpected request fields")
    encoded = _decode(outer["request"])
    data = json.loads(encoded.decode("utf-8"), object_pairs_hook=_object)
    if not isinstance(data, dict) or set(data) != {
        "type",
        "publicKey",
        "vpnPublic",
        "nonce",
    }:
        raise ValueError("unexpected device fields")
    if (
        data["type"] != "xt-device-v1"
        or not isinstance(data["nonce"], str)
        or str(UUID(data["nonce"])) != data["nonce"]
    ):
        raise ValueError("invalid request type or nonce")
    peer = _decode(data["vpnPublic"])
    if len(peer) != 32 or not any(peer):
        raise ValueError("invalid peer")
    spki = _decode(data["publicKey"])
    key = serialization.load_der_public_key(spki)
    if not isinstance(key, ec.EllipticCurvePublicKey) or not isinstance(
        key.curve, ec.SECP256R1
    ):
        raise TypeError("invalid device key")
    try:
        key.verify(_decode(outer["proof"]), encoded, ec.ECDSA(hashes.SHA256()))
    except InvalidSignature as exc:
        raise ValueError("invalid device proof") from exc
    return Request(sha256(encoded).hexdigest(), spki, data["vpnPublic"])


@dataclass(frozen=True)
class Registration:
    profile: dict
    active: bool
    ready: bool


def _certificate(text: str, *, ca: bool, now: int) -> x509.Certificate:
    """Mirror the certificate roles expected by the Android profile importer."""
    cert = x509.load_der_x509_certificate(_decode(text))
    try:
        authority = cert.extensions.get_extension_for_class(
            x509.BasicConstraints
        ).value.ca
    except x509.ExtensionNotFound:
        authority = False
    if authority != ca:
        raise ValueError("unexpected certificate role")
    if not ca:
        uses = cert.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
        if x509.oid.ExtendedKeyUsageOID.CLIENT_AUTH not in uses:
            raise ValueError("client certificate required")
    if (
        cert.not_valid_before_utc.timestamp() > now
        or cert.not_valid_after_utc.timestamp() < now + 120
    ):
        raise ValueError("certificate outside registration window")
    return cert


def _public_fields(profile: dict, request: Request, now: int) -> dict:
    address, generation = profile["address"], profile["generation"]
    if type(address) is not int or not 2 <= address <= 254:
        raise ValueError("invalid address")
    if type(generation) is not int or not 0 < generation < 2**63:
        raise ValueError("invalid generation")
    peer = _decode(profile["serverVpnPublic"])
    if len(peer) != 32 or not any(peer):
        raise ValueError("invalid server peer")
    leaf = _certificate(profile["certificate"], ca=False, now=now)
    actual = leaf.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    if actual != request.public_key:
        raise ValueError("wrong device")
    login = _certificate(profile["loginCa"], ca=True, now=now)
    gateway = _certificate(profile["gatewayCa"], ca=True, now=now)
    expiry = min(int(c.not_valid_after_utc.timestamp()) for c in (leaf, login, gateway))
    return {
        "address": address,
        "generation": generation,
        "serverVpnPublic": _b64(peer),
        "certificate": _b64(leaf.public_bytes(serialization.Encoding.DER)),
        "loginCa": _b64(login.public_bytes(serialization.Encoding.DER)),
        "gatewayCa": _b64(gateway.public_bytes(serialization.Encoding.DER)),
        "expires": min(now + 900, expiry),
    }


def issue(
    raw: bytes,
    register: Callable[[Request], Registration],
    *,
    account_id: str,
    public_ip: str,
    signer: ec.EllipticCurvePrivateKey,
) -> bytes:
    """Return the existing local socket status line and signed public profile.

    The operator owns idempotency, revocation and rollback. It must report
    readiness only after the new device can access the intended workspace.
    """
    try:
        request = verify_request(raw)
    except (ValueError, TypeError, RecursionError, UnsupportedAlgorithm):
        return b"400\n"
    if not account_id or not isinstance(signer.curve, ec.SECP256R1):
        return b"503\n"
    endpoint = str(IPv4Address(public_ip)) + ":51820"
    try:
        result = register(request)
    except BlockingIOError:
        return b"423\n"
    except PermissionError:
        return b"403\n"
    except FileExistsError:
        return b"409\n"
    if not isinstance(result, Registration) or not isinstance(result.profile, dict):
        return b"503\n"
    if result.active is not True or result.profile.get("revoked"):
        return b"403\n"
    if result.ready is not True:
        return b"503\n"
    expected = {
        "type": "xt-profile-v1",
        "device": request.device,
        "account": account_id,
        "endpoint": endpoint,
        "peer": request.peer,
        "requestHash": request.digest,
    }
    if any(result.profile.get(key) != value for key, value in expected.items()):
        return b"403\n"
    # Project validated public data only. Private host state is never serialized.
    try:
        profile = {
            **expected,
            **_public_fields(result.profile, request, int(time.time())),
        }
    except (
        KeyError,
        ValueError,
        TypeError,
        UnsupportedAlgorithm,
        x509.ExtensionNotFound,
        x509.DuplicateExtension,
    ):
        return b"403\n"
    message = json.dumps(profile, separators=(",", ":")).encode()
    signature = signer.sign(message, ec.ECDSA(hashes.SHA256()))
    return (
        b"200\n"
        + json.dumps(
            {
                "enrollment": _b64(message),
                "signature": _b64(signature),
                "issuer": "account-v1",
            },
            separators=(",", ":"),
        ).encode()
    )
