"""Private Windows account service. Only device-login can use this Unix socket."""

import fcntl
import grp
import hashlib
import hmac
import os
import re
import secrets
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import account

LIFETIME = 30 * 86400


def atomic(path, doc, group=None):
    fd, tmp = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as out:
            out.write(account.encode(doc))
            if group is not None:
                os.fchown(fd, 0, group)
                os.fchmod(fd, 0o640)
            out.flush()
            os.fsync(fd)
        os.replace(tmp, path)
        dfd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    finally:
        Path(tmp).unlink(missing_ok=True)


def digest(text):
    return hashlib.sha256(text.encode("ascii")).hexdigest()


def invalid(status):
    return {"status": status}


def dispatch(msg, owner=account.OWNER, now=None, group=None):
    now = int(time.time()) if now is None else now
    if not isinstance(msg, dict) or set(msg) != {"action", "binding", "data"}:
        return invalid(400)
    action, binding, data = msg["action"], msg["binding"], msg["data"]
    shapes = {
        "login": {"login", "password"},
        "resume": {"session"},
        "logout": {"session"},
        "password": {"session", "old", "next"},
    }
    if (
        not isinstance(action, str)
        or action not in shapes
        or not isinstance(data, dict)
        or set(data) != shapes[action]
        or not all(isinstance(v, str) and 0 < len(v) <= 256 for v in data.values())
        or not isinstance(binding, str)
        or not re.fullmatch("[0-9a-f]{64}", binding)
    ):
        return invalid(400)
    base = owner.parent
    session = base / "desktop-session.json"
    failures = base / "desktop-attempts.json"
    with (base / "desktop.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not owner.is_file():
            return invalid(403)
        record = account.strict(owner.read_bytes())
        if record["account"] != account.OWNER_ID or record["v"] != 1:
            return invalid(403)
        if action != "login":
            if (
                not re.fullmatch("[a-zA-Z0-9_-]{43}", data["session"])
                or not session.exists()
            ):
                return invalid(401)
            saved = account.strict(session.read_bytes())
            if not (
                saved["binding"] == binding
                and saved["until"] > now
                and saved["version"] == record["salt"]
                and hmac.compare_digest(saved["digest"], digest(data["session"]))
            ):
                return invalid(401)
            if action == "logout":
                session.unlink()
                return {"status": 200}
            if action == "resume":
                return {"status": 200, "until": saved["until"]}
        attempts = account.strict(failures.read_bytes()) if failures.exists() else []
        attempts = [t for t in attempts if t > now - 60]
        if len(attempts) >= 6:
            return invalid(429)
        login, pw = (
            (data["login"], data["password"])
            if action == "login"
            else (record["email"], data["old"])
        )
        if not account.matches(record, login, pw):
            atomic(failures, attempts + [now])
            return invalid(401 if action == "login" else 422)
        failures.unlink(missing_ok=True)
        if action == "password":
            if account.matches(record, login, data["next"]):
                return invalid(409)
            try:
                replacement = account.register(
                    {
                        "phone": record["phone"],
                        "email": record["email"],
                        "password": data["next"],
                    }
                )
            except ValueError:
                return invalid(400)
            # A changed salt also invalidates the old session after a power loss.
            atomic(owner, replacement, group)
            session.unlink(missing_ok=True)
            return {"status": 200}
        token = secrets.token_urlsafe(32)
        until = now + LIFETIME
        atomic(
            session,
            {
                "binding": binding,
                "digest": digest(token),
                "version": record["salt"],
                "until": until,
            },
        )
        return {"status": 200, "session": token, "until": until}


def main():
    account.configured()
    os.umask(0o077)
    try:
        raw = sys.stdin.buffer.read(8193)
        if len(raw) > 8192:
            result = invalid(400)
        else:
            result = dispatch(
                account.strict(raw), group=grp.getgrnam(account.GROUP).gr_gid
            )
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
        result = invalid(503)
    sys.stdout.buffer.write(account.encode(result))


if __name__ == "__main__":
    main()
