import secrets
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import account
import desktop


class Desktop(unittest.TestCase):
    def setUp(self):
        from unittest.mock import patch

        setting = patch.object(account, "OWNER_ID", "fixture-owner")
        setting.start()
        self.addCleanup(setting.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "owner.json"
        self.email = "owner@example.test"
        self.phone = "138" + "0" * 8
        self.pw = secrets.token_urlsafe(24)
        account.persist(
            account.register(
                {"phone": self.phone, "email": self.email, "password": self.pw}
            ),
            self.path,
            None,
        )
        self.now = 10000
        self.binding = secrets.token_hex(32)

    def call(self, action, **data):
        return desktop.dispatch(
            {"action": action, "data": data, "binding": self.binding},
            self.path,
            self.now,
        )

    def login(self, login):
        return self.call("login", login=login, password=self.pw)["session"]

    def test_alias_logout_and_rotation(self):
        first = self.login(self.phone)
        s = self.login(self.email)
        self.assertEqual(401, self.call("resume", session=first)["status"])
        self.assertEqual(200, self.call("resume", session=s)["status"])
        self.assertNotIn(s, (self.path.parent / "desktop-session.json").read_text())
        self.assertEqual(200, self.call("logout", session=s)["status"])
        self.assertEqual(401, self.call("resume", session=s)["status"])

    def test_certificate_and_expiry(self):
        s = self.login(self.email)
        old = self.binding
        self.binding = secrets.token_hex(32)
        self.assertEqual(401, self.call("resume", session=s)["status"])
        self.binding = old
        self.now += desktop.LIFETIME
        self.assertEqual(401, self.call("resume", session=s)["status"])

    def test_change(self):
        s = self.login(self.phone)
        new = str(100000 + secrets.randbelow(900000))
        self.assertEqual(
            422, self.call("password", session=s, old="no", next=new)["status"]
        )
        self.assertEqual(
            400, self.call("password", session=s, old=self.pw, next="short")["status"]
        )
        self.assertEqual(
            409, self.call("password", session=s, old=self.pw, next=self.pw)["status"]
        )
        self.assertEqual(
            200, self.call("password", session=s, old=self.pw, next=new)["status"]
        )
        self.assertEqual(401, self.call("resume", session=s)["status"])
        self.assertEqual(
            401, self.call("login", login=self.phone, password=self.pw)["status"]
        )
        self.pw = new
        self.login(self.email)
        self.login(self.phone)
        self.assertTrue(
            account.matches(account.strict(self.path.read_bytes()), self.phone, new)
        )

    def test_throttle(self):
        for i in range(6):
            self.assertEqual(
                401, self.call("login", login=self.email, password="wrong")["status"]
            )
        self.assertEqual(
            429, self.call("login", login=self.phone, password=self.pw)["status"]
        )
        self.now += 61
        self.login(self.phone)

    def test_shape(self):
        self.assertEqual(
            400,
            self.call("login", login=self.phone, password=self.pw, account="other")[
                "status"
            ],
        )
        self.assertEqual(400, self.call("token")["status"])


if __name__ == "__main__":
    unittest.main()
