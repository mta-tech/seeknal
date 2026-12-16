"""A malformed JWKS must fail with a clear ServerConfigError naming the key."""

from __future__ import annotations

import base64

import pytest

from seeknal.runtime.jwks_config import ServerConfigError, parse_jwks


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


@pytest.mark.parametrize(
    ("x", "y", "message"),
    [
        ("!!not-base64!!", _b64(b"\1" * 32), "invalid base64url"),
        (_b64(b"\1" * 31), _b64(b"\1" * 32), "32 bytes"),
        (_b64(b"\1" * 32), _b64(b"\1" * 32), "Failed to load EC public key"),
    ],
    ids=["bad-encoding", "wrong-length", "not-on-curve"],
)
def test_bad_coordinates_name_the_key(x: str, y: str, message: str) -> None:
    jwks = {"keys": [{"kty": "EC", "crv": "P-256", "kid": "key-1", "x": x, "y": y}]}
    with pytest.raises(ServerConfigError, match=message) as excinfo:
        parse_jwks(jwks)
    assert "key-1" in str(excinfo.value)
