"""Shared JWKS and secret-file permission helpers for Atlas Runtime and governed Ask."""

from __future__ import annotations

import json
import os

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

from seeknal.runtime.grant_crypto import _b64url_decode


class ServerConfigError(Exception):
    """Raised when runtime/JWKS configuration or secret file permissions are invalid."""


def parse_jwks(data_or_str: dict | list | str) -> dict[str, str]:
    """Parse JWKS into a mapping of kid to PEM-encoded EC P-256 public key string."""
    if isinstance(data_or_str, str):
        try:
            raw = json.loads(data_or_str)
        except json.JSONDecodeError as exc:
            raise ServerConfigError(
                f"Invalid JSON in JWKS at line {exc.lineno}, column {exc.colno} ({exc.msg})"
            ) from exc
        except Exception as exc:
            raise ServerConfigError("Invalid JSON in JWKS") from exc
    else:
        raw = data_or_str

    if isinstance(raw, dict):
        if "keys" in raw:
            keys_list = raw["keys"]
        elif "kty" in raw:
            keys_list = [raw]
        else:
            raise ServerConfigError("JWKS must contain a 'keys' array")
    elif isinstance(raw, list):
        keys_list = raw
    else:
        raise ServerConfigError(
            f"JWKS must be an object or list, got {type(raw).__name__}"
        )

    if not isinstance(keys_list, list):
        raise ServerConfigError("JWKS 'keys' must be a list")
    if not keys_list:
        raise ServerConfigError("JWKS keys list must not be empty")

    seen_kids: set[str] = set()
    result: dict[str, str] = {}

    for i, key in enumerate(keys_list):
        if not isinstance(key, dict):
            raise ServerConfigError(f"JWK entry {i} must be an object")

        kid = key.get("kid")
        if not kid or not isinstance(kid, str) or not kid.strip():
            raise ServerConfigError(f"JWK entry {i} missing required 'kid'")
        kid_str = kid.strip()
        if kid_str in seen_kids:
            raise ServerConfigError(f"Duplicate kid '{kid_str}' in JWKS")
        seen_kids.add(kid_str)

        if "d" in key:
            raise ServerConfigError(f"JWK '{kid_str}' contains private key member 'd'")

        kty = key.get("kty")
        if kty != "EC":
            raise ServerConfigError(
                f"JWK '{kid_str}' has unsupported kty '{kty}', expected 'EC'"
            )

        crv = key.get("crv")
        if crv != "P-256":
            raise ServerConfigError(
                f"JWK '{kid_str}' has unsupported curve '{crv}', expected 'P-256'"
            )

        x_b64 = key.get("x")
        y_b64 = key.get("y")
        if (
            not x_b64
            or not isinstance(x_b64, str)
            or not y_b64
            or not isinstance(y_b64, str)
        ):
            raise ServerConfigError(
                f"JWK '{kid_str}' missing required 'x' or 'y' coordinate"
            )

        try:
            x_bytes = _b64url_decode(x_b64)
            y_bytes = _b64url_decode(y_b64)
        except Exception as exc:
            raise ServerConfigError(
                f"JWK '{_safe_label(kid_str)}' has invalid base64url coordinate"
            ) from exc

        if len(x_bytes) != 32 or len(y_bytes) != 32:
            raise ServerConfigError(
                f"JWK '{_safe_label(kid_str)}' coordinates must each be 32 bytes for P-256"
            )

        try:
            x_int = int.from_bytes(x_bytes, "big")
            y_int = int.from_bytes(y_bytes, "big")
            pub_numbers = ec.EllipticCurvePublicNumbers(x_int, y_int, ec.SECP256R1())
            pub_key = pub_numbers.public_key()
            pem_bytes = pub_key.public_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PublicFormat.SubjectPublicKeyInfo,
            )
            result[kid_str] = pem_bytes.decode("ascii")
        except Exception as exc:
            raise ServerConfigError(
                f"Failed to load EC public key for kid '{_safe_label(kid_str)}'"
            ) from exc

    if not result:
        raise ServerConfigError("JWKS resulted in empty key set")
    return result


def check_file_not_group_world_readable(
    path: str, description: str = "Secret file"
) -> None:
    """Refuse files that are group- or world-readable (mode has any of 0o044)."""
    if not os.path.exists(path):
        return
    st = os.stat(path)
    if (st.st_mode & 0o044) != 0:
        raise ServerConfigError(f"{description} '{path}' is group- or world-readable")

