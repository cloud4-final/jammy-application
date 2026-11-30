"""Authenticate all operator dashboard requests."""

import base64
import binascii
import hmac
import json
from dataclasses import dataclass, field
from pathlib import Path

from jammy_common.config import ConfigError

CHALLENGE = 'Basic realm="jammy-dashboard"'
DUMMY_PASSWORD = b"jammy-dashboard-unknown-user"


@dataclass(frozen=True)
class BasicAuth:
    users: dict[str, bytes] = field(repr=False)

    @classmethod
    def from_file(cls, filename: str) -> BasicAuth:
        try:
            users = json.loads(Path(filename).read_text(encoding="utf-8"))
            if not isinstance(users, dict) or not users or not all(
                name and ":" not in name and isinstance(password, str) and password
                for name, password in users.items()
            ):
                raise ValueError
            credentials = {name: password.encode() for name, password in users.items()}
            for name in credentials:
                name.encode()
        except (OSError, ValueError):
            raise ConfigError(
                "DASHBOARD_USERS_FILE must contain a non-empty username-to-password mapping"
            ) from None
        return cls(credentials)

    def accepts(self, authorization: str) -> bool:
        scheme, _, token = authorization.partition(" ")
        if scheme.lower() != "basic":
            return False
        try:
            name, separator, password = base64.b64decode(token, validate=True).partition(b":")
            expected = self.users.get(name.decode())
        except (binascii.Error, ValueError):
            return False
        matched = hmac.compare_digest(password, expected if expected is not None else DUMMY_PASSWORD)
        return bool(separator and matched and expected is not None)
