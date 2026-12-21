"""End-to-end account issuance on synthetic keys, without a VPN or host administrator."""

import base64
import datetime as dt
import json
import secrets
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import account
import enrollment
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from test_owner import new_request


def certificate(spki=None, *, client=True):
    now = dt.datetime.now(dt.timezone.utc)
    ca = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "fixture")])
    authority = spki is None
    builder = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(
            ca.public_key() if authority else serialization.load_der_public_key(spki)
        )
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(minutes=1))
        .not_valid_after(now + dt.timedelta(days=1))
        .add_extension(
            x509.BasicConstraints(ca=authority, path_length=None), critical=True
        )
    )
    if not authority:
        usage = x509.oid.ExtendedKeyUsageOID
        purpose = usage.CLIENT_AUTH if client else usage.SERVER_AUTH
        builder = builder.add_extension(
            x509.ExtendedKeyUsage([purpose]), critical=False
        )
    cert = builder.sign(ca, hashes.SHA256())
    return base64.b64encode(cert.public_bytes(serialization.Encoding.DER)).decode()


class EnrollmentTests(unittest.TestCase):
    def setUp(self):
        self.signer = ec.generate_private_key(ec.SECP256R1())
        self.options = {
            "account_id": "fixture-owner",
            "public_ip": "192.0.2.32",
            "signer": self.signer,
        }
        self.raw = account.encode(new_request())
        req = enrollment.verify_request(self.raw)
        self.profile = {
            "type": "xt-profile-v1",
            "account": "fixture-owner",
            "device": req.device,
            "endpoint": "192.0.2.32:51820",
            "peer": req.peer,
            "requestHash": req.digest,
            "certificate": certificate(req.public_key),
            "address": 2,
            "generation": 1,
            "loginCa": certificate(),
            "gatewayCa": certificate(),
            "serverVpnPublic": base64.b64encode(secrets.token_bytes(32)).decode(),
            "internal": "omit-me",
        }

    def test_alias_through_signed_device_response(self):
        attempts = []

        def register(req):
            attempts.append(req)
            return enrollment.Registration(self.profile, True, True)

        def adapter(device):
            self.assertEqual(set(device), {"request", "proof"})
            return enrollment.issue(account.encode(device), register, **self.options)

        secret = secrets.token_urlsafe(20)
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(account, "OWNER_ID", "fixture-owner"),
        ):
            path = Path(tmp) / "owner.json"
            account.persist(
                account.register(
                    {
                        "phone": "+12025550123",
                        "email": "user@example.test",
                        "password": secret,
                    }
                ),
                path,
                None,
            )
            payload = {
                "login": "user@example.test",
                "password": secret,
                "device": json.loads(self.raw),
            }
            response = account.authenticate(account.encode(payload), path, adapter)
        self.assertEqual(len(attempts), 1)
        status, body = response.split(b"\n", 1)
        self.assertEqual(status, b"200")
        signed = json.loads(body)
        self.assertEqual(signed["issuer"], "account-v1")
        data = base64.b64decode(signed["enrollment"])
        self.signer.public_key().verify(
            base64.b64decode(signed["signature"]), data, ec.ECDSA(hashes.SHA256())
        )
        profile = json.loads(data)
        self.assertEqual(profile["requestHash"], attempts[0].digest)
        self.assertNotIn("internal", profile)
        self.assertNotIn(secret.encode(), data)
        self.assertNotIn(b"user@example.test", data)

    def test_state_and_identity_must_agree(self):
        cases = [
            (False, True, {}, 403),
            (True, False, {}, 503),
            (True, True, {"revoked": True}, 403),
            (True, True, {"account": "elsewhere"}, 403),
            (True, True, {"device": "wrong"}, 403),
            (True, True, {"peer": "different"}, 403),
            (True, True, {"endpoint": "192.0.2.99:51820"}, 403),
            (
                True,
                True,
                {
                    "certificate": certificate(
                        enrollment.verify_request(
                            account.encode(new_request())
                        ).public_key
                    )
                },
                403,
            ),
        ]
        for active, ready, changes, code in cases:
            with self.subTest(active=active, ready=ready, fields=list(changes)):
                registration = enrollment.Registration(
                    {**self.profile, **changes}, active, ready
                )
                result = enrollment.issue(
                    self.raw, lambda _, entry=registration: entry, **self.options
                )
                self.assertEqual(result, f"{code}\n".encode())

    def test_rejects_profiles_the_mobile_importer_cannot_use(self):
        device = enrollment.verify_request(self.raw)
        for field, value in [
            ("address", 1),
            ("address", 255),
            ("address", "2"),
            ("generation", 0),
            ("generation", True),
            ("generation", 2**63),
            ("serverVpnPublic", "AA=="),
            ("gatewayCa", self.profile["certificate"]),
            ("loginCa", "not-a-certificate"),
            ("certificate", self.profile["loginCa"]),
            ("certificate", certificate(device.public_key, client=False)),
        ]:
            with self.subTest(field=field):
                changed = {**self.profile, field: value}
                record = enrollment.Registration(changed, True, True)
                result = enrollment.issue(
                    self.raw, lambda _, entry=record: entry, **self.options
                )
                self.assertEqual(result, b"403\n")

    def test_missing_host_fields_produce_no_signed_response(self):
        for field in self.profile.keys() - {"internal"}:
            with self.subTest(field=field):
                partial = self.profile.copy()
                del partial[field]
                record = enrollment.Registration(partial, True, True)
                result = enrollment.issue(
                    self.raw, lambda _, entry=record: entry, **self.options
                )
                self.assertEqual(result, b"403\n")

    def test_invalid_request_never_registers(self):
        for raw in (
            b"{}",
            b"bad",
            self.raw.replace(b'"proof":', b'"proof":"", "proof":'),
        ):
            response = enrollment.issue(
                raw, lambda _: self.fail("unexpected registration"), **self.options
            )
            self.assertEqual(response, b"400\n")

    def test_registration_outcomes(self):
        for error, code in [
            (BlockingIOError, 423),
            (PermissionError, 403),
            (FileExistsError, 409),
        ]:

            def unavailable(_, error=error):
                raise error()

            self.assertEqual(
                enrollment.issue(self.raw, unavailable, **self.options),
                f"{code}\n".encode(),
            )
