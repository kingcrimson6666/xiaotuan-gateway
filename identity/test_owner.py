import base64
import secrets
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import account
import enrollment
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives import serialization as ser
from cryptography.hazmat.primitives.asymmetric import ec


def new_request():
    secret = ec.generate_private_key(ec.SECP256R1())
    b64 = lambda v: base64.b64encode(v).decode()
    key = b64(
        secret.public_key().public_bytes(
            ser.Encoding.DER, ser.PublicFormat.SubjectPublicKeyInfo
        )
    )
    raw = account.encode(
        {
            "type": "xt-device-v1",
            "publicKey": key,
            "vpnPublic": b64(secrets.token_bytes(32)),
            "nonce": "11111111-1111-4111-8111-111111111111",
        }
    )
    return {
        "request": b64(raw),
        "proof": b64(secret.sign(raw, ec.ECDSA(hashes.SHA256()))),
    }


class AccountTest(unittest.TestCase):
    def setUp(self):
        from unittest.mock import patch

        setting = patch.object(account, "OWNER_ID", "fixture-owner")
        setting.start()
        self.addCleanup(setting.stop)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.p = Path(self.tmp.name) / "account"
        self.data = {
            "phone": "138" + "0" * 8,
            "email": "owner@example.test",
            "password": secrets.token_urlsafe(24),
        }
        self.record = account.register(self.data)
        account.persist(self.record, self.p, None)
        self.sent = []
        self.device = new_request()

    def auth(self, login, pw=None, **kw):
        raw = account.encode(
            dict(
                login=login,
                password=self.data["password"] if pw is None else pw,
                device=self.device,
                **kw,
            )
        )

        def issue_only_device(payload):
            self.sent.append(payload)
            return b"200"

        return account.authenticate(raw, self.p, issue_only_device)

    def test_two_aliases(self):
        for login in [
            "138" + "0" * 8,
            " +86 138-0000-0000 ",
            "owner@example.test",
            "  OWNER@EXAMPLE.TEST  ",
        ]:
            self.assertEqual(self.auth(login), b"200")
        self.assertEqual(self.sent, [self.device] * 4)

    def test_password_and_alias_failure(self):
        self.assertEqual(self.auth("+12025550123"), b"401\n")
        self.assertEqual(self.auth("owner@example.test", "invalid"), b"401\n")
        self.assertEqual(self.auth("other@example.test"), b"401\n")
        self.assertEqual(self.auth("138" + "0" * 8, account="another"), b"400\n")
        self.assertEqual(self.sent, [])

    def test_never_store_plaintext(self):
        self.assertNotIn(self.data["password"].encode(), self.p.read_bytes())
        self.assertNotEqual(
            account.register(self.data)["argon2id"], self.record["argon2id"]
        )
        with self.assertRaises(FileExistsError):
            account.persist(self.record, self.p, None)

    def test_lengths(self):
        for length in (5, 129):
            with self.assertRaises(ValueError):
                account.register({**self.data, "password": "x" * length})
        for pw in (str(100000 + secrets.randbelow(900000)), secrets.token_hex(64)):
            record = account.register({**self.data, "password": pw})
            self.assertTrue(account.matches(record, self.data["email"], pw))
            self.assertTrue(account.matches(record, self.data["phone"], pw))

    def test_input(self):
        for k, v in [("phone", "12"), ("email", "me@"), ("password", "short")]:
            with self.assertRaises(ValueError):
                account.register({**self.data, k: v})
        with self.assertRaises(ValueError):
            account.strict(b'{"a":1,"a":2}')
        self.assertEqual(account.authenticate(b"{}", self.p), b"400\n")

    def test_proof(self):
        request = enrollment.verify_request(account.encode(self.device))
        self.assertEqual(request.device, "android-" + request.digest[:12])
        self.device["proof"] = new_request()["proof"]
        with self.assertRaises(ValueError):
            enrollment.verify_request(account.encode(self.device))

    def test_no_identity_fallback(self):
        from unittest.mock import patch

        with patch.object(account, "OWNER_ID", ""), self.assertRaises(ValueError):
            account.register(self.data)


if __name__ == "__main__":
    unittest.main()
