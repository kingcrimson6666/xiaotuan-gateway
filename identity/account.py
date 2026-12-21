"""One pilot, one owner. Initialization only on trusted operator stdin."""

import grp
import hmac
import json
import os
import re
import socket
import sys
import tempfile
import unicodedata
from pathlib import Path

from cryptography.hazmat.primitives.kdf.argon2 import Argon2id

OWNER = Path(os.getenv("XT_IDENTITY_DIR", "/var/lib/xiaotuan/identity")) / "owner.json"
OWNER_ID = os.environ.get("XT_OWNER_ID", "")
GROUP = os.environ.get("XT_IDENTITY_GROUP", "xt-owner-check")
ISSUE_SOCKET = os.environ.get("XT_ISSUE_SOCKET", "/run/xt-owner-issue.sock")


def configured():
    if (
        not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}", OWNER_ID)
        or not OWNER.is_absolute()
    ):
        raise ValueError(
            "Set the server-side owner identity and absolute state directory"
        )


def encode(data):
    return json.dumps(data, separators=(",", ":"), ensure_ascii=True).encode("ascii")


def strict(raw):
    def unique(pairs):
        d = dict(pairs)
        if len(d) != len(pairs):
            raise ValueError()
        return d

    return json.loads(raw.decode("utf8"), object_pairs_hook=unique)


def phone(text):
    v = re.sub(r"[ ()-]", "", text.strip())
    if re.fullmatch(r"1[3-9][0-9]{9}", v):
        v = "+86" + v
    if not re.fullmatch(r"\+[1-9][0-9]{7,14}", v):
        raise ValueError()
    return v


def email(text):
    v = text.strip().lower()
    if (
        len(v) > 254
        or ".." in v
        or v.startswith(".")
        or ".@" in v
        or not re.fullmatch(
            r"[a-z0-9.!#$%&'*+/=?^_{}|~-]{1,64}@[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+",
            v,
        )
    ):
        raise ValueError()
    return v


def derive(pw, salt):
    return Argon2id(
        salt=salt, length=32, iterations=2, lanes=1, memory_cost=19456
    ).derive(unicodedata.normalize("NFC", pw).encode("utf8"))


def register(data):
    configured()
    if (
        not isinstance(data, dict)
        or set(data) != {"phone", "email", "password"}
        or not all(isinstance(x, str) for x in data.values())
    ):
        raise ValueError()
    p, e, pw = phone(data["phone"]), email(data["email"]), data["password"]
    pw = unicodedata.normalize("NFC", pw)
    if (
        not 6 <= len(pw) <= 128
        or not pw.strip()
        or any(ord(c) < 32 for c in pw)
        or pw.strip().lower() in (p, e, p.removeprefix("+86"))
    ):
        raise ValueError()
    salt = os.urandom(16)
    return {
        "v": 1,
        "account": OWNER_ID,
        "phone": p,
        "email": e,
        "salt": salt.hex(),
        "argon2id": derive(pw, salt).hex(),
    }


def persist(record, path, group):
    # link is a no-clobber atomic publish, including concurrent first binds.
    fd, temp = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(encode(record))
            f.flush()
            if group is not None:
                os.fchown(fd, 0, group)
            os.fchmod(fd, 0o640 if group is not None else 0o600)
            os.fsync(fd)
        os.link(temp, path)
    finally:
        Path(temp).unlink(missing_ok=True)


def matches(record, login, pw):
    configured()
    if record["v"] != 1 or record["account"] != OWNER_ID:
        return False
    field = "email" if "@" in login else "phone"
    try:
        value = email(login) if field == "email" else phone(login)
    except ValueError:
        value = ""
    check = derive(pw, bytes.fromhex(record["salt"]))
    ok = hmac.compare_digest(check, bytes.fromhex(record["argon2id"]))
    return hmac.compare_digest(value, record[field]) and ok


def provision(device):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(125)
        s.connect(ISSUE_SOCKET)
        s.sendall(encode(device))
        s.shutdown(socket.SHUT_WR)
        with s.makefile("rb") as reader:
            return reader.read(33000)


def authenticate(raw, path=OWNER, issue=provision):
    if len(raw) > 8192:
        return b"400\n"
    try:
        val = strict(raw)
        if not isinstance(val, dict) or set(val) != {"login", "password", "device"}:
            return b"400\n"
        device = val["device"]
        if (
            not isinstance(device, dict)
            or set(device) != {"request", "proof"}
            or not all(
                isinstance(x, str) and 1 <= len(x) <= 2048 for x in device.values()
            )
        ):
            return b"400\n"
        if not all(
            isinstance(val[k], str) and len(val[k]) <= 256
            for k in ("login", "password")
        ):
            return b"400\n"
        if not path.exists():
            derive(val["password"], bytes(16))
            return b"401\n"
        if not matches(strict(path.read_bytes()), val["login"], val["password"]):
            return b"401\n"
    except (ValueError, TypeError, RecursionError, KeyError):
        return b"400\n"
    return issue(device)


def main():
    configured()
    if sys.argv[1] == "check":
        try:
            out = authenticate(sys.stdin.buffer.read(8193))
        except (
            OSError,
            ValueError,
            TypeError,
            KeyError,
            OverflowError,
            RecursionError,
        ):
            out = b"503\n"
        sys.stdout.buffer.write(out)
    elif sys.argv[1] == "bind":
        if os.getuid() != 0:
            sys.exit(1)
        if OWNER.exists():
            print("ALREADY_BOUND")
            return
        try:
            rec = register(strict(sys.stdin.buffer.read(4097)))
            persist(rec, OWNER, grp.getgrnam(GROUP).gr_gid)
            print("BOUND")
        except FileExistsError:
            print("ALREADY_BOUND")
        except (TypeError, ValueError, RecursionError):
            print("INVALID")
    elif sys.argv[1] == "status":
        print("BOUND" if OWNER.is_file() else "EMPTY")
    else:
        sys.exit(2)


if __name__ == "__main__":
    os.umask(0o077)
    main()
