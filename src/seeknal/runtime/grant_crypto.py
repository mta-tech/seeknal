"""Grant token signing and verification using ES256 compact JWS."""

from __future__ import annotations

import base64
import json
import math
import re
import time
from collections.abc import Collection, Mapping
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import (
    decode_dss_signature,
    encode_dss_signature,
)

B64URL_PATTERN = re.compile(r"^[A-Za-z0-9_-]+\Z")


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for name, value in pairs:
        if name in obj:
            raise ValueError("Duplicate JSON key")
        obj[name] = value
    return obj


class EnforcementError(ValueError):
    """A runtime policy refusal with a stable error code."""

    code = "access_denied"

    def __init__(self, message: str = "", *, code: str | None = None) -> None:
        super().__init__(message)
        if code is not None:
            self.code = code


class GrantTokenError(EnforcementError):
    """Raised when grant token verification or decoding fails."""

    code = "grant_invalid"


class GrantExpiredError(GrantTokenError):
    """Raised when a grant or cancel token has expired."""

    code: str = "grant_expired"


def _attach_verified_identity(exc: GrantTokenError, claims: Mapping[str, Any]) -> GrantTokenError:
    """Attach verified jti/sub from signature+issuer+audience verified claims."""
    jti_val = claims.get("jti")
    sub_val = claims.get("sub")
    if isinstance(jti_val, str) and jti_val:
        exc.audit_id = jti_val
    if isinstance(sub_val, str) and sub_val:
        exc.subject = sub_val
    return exc


def _b64url_encode(data: bytes) -> str:
    """Encode bytes to unpadded base64url string."""
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(s: str) -> bytes:
    """Decode unpadded base64url string to bytes."""
    if not isinstance(s, str) or not s or not B64URL_PATTERN.fullmatch(s):
        raise GrantTokenError("Invalid base64url segment")
    rem = len(s) % 4
    if rem == 1:
        raise GrantTokenError("Invalid base64url segment")
    padded = s + ("=" * ((4 - rem) % 4))
    try:
        data = base64.urlsafe_b64decode(padded.encode("ascii"))
    except Exception as exc:
        raise GrantTokenError("Failed to decode base64url segment") from exc
    canonical = base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")
    if canonical != s:
        raise GrantTokenError("Invalid base64url segment")
    return data


MAX_GRANT_ROWS = 2_147_483_647


def _parse_numeric_claim(val: Any, name: str) -> float:
    """Parse and validate numeric claim, rejecting booleans, strings, non-numbers, NaN and infinity."""
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise GrantTokenError(f"'{name}' claim must be a JSON number")
    try:
        f = float(val)
    except (ValueError, TypeError, OverflowError):
        raise GrantTokenError(f"'{name}' claim must be a number")
    if math.isnan(f) or math.isinf(f):
        raise GrantTokenError(f"'{name}' claim must be finite")
    return f


def _validate_grant_payload_types(claims: Mapping[str, Any]) -> None:
    """Validate structural types of known grant payload claims, failing closed with GrantTokenError."""
    for str_claim in ("sub", "ws", "jti", "sql_sha256"):
        if str_claim in claims:
            val = claims[str_claim]
            if not isinstance(val, str):
                raise GrantTokenError(f"'{str_claim}' claim must be a string")

    if "max_rows" in claims:
        max_rows = claims["max_rows"]
        if isinstance(max_rows, bool) or not isinstance(max_rows, int):
            raise GrantTokenError("'max_rows' claim must be an integer")
        if max_rows < 1 or max_rows > MAX_GRANT_ROWS:
            raise GrantTokenError(
                f"'max_rows' claim must be between 1 and {MAX_GRANT_ROWS}"
            )

    if "execution_timeout_seconds" in claims:
        timeout = _parse_numeric_claim(
            claims["execution_timeout_seconds"], "execution_timeout_seconds"
        )
        if timeout <= 0 or timeout > 300:
            raise GrantTokenError(
                "'execution_timeout_seconds' claim must be between 0 and 300"
            )

    if "act" in claims:
        act = claims["act"]
        if not isinstance(act, dict):
            raise GrantTokenError("'act' claim must be a JSON object")
        if set(act.keys()) != {"sub", "typ"}:
            raise GrantTokenError("'act' claim must have exactly 'sub' and 'typ' fields")
        act_sub = act.get("sub")
        if not isinstance(act_sub, str) or not act_sub:
            raise GrantTokenError("'act.sub' claim must be a non-empty string")
        act_typ = act.get("typ")
        if not isinstance(act_typ, str) or not act_typ:
            raise GrantTokenError("'act.typ' claim must be a non-empty string")

    if "tables" in claims:
        tables = claims["tables"]
        if not isinstance(tables, dict):
            raise GrantTokenError("'tables' claim must be a JSON object")
        for tbl_name, tbl_spec in tables.items():
            if not isinstance(tbl_name, str) or not tbl_name:
                raise GrantTokenError("'tables' keys must be non-empty strings")
            if not isinstance(tbl_spec, dict):
                raise GrantTokenError(
                    f"'tables.{tbl_name}' claim must be a JSON object"
                )
            if "columns" in tbl_spec:
                cols = tbl_spec["columns"]
                if not isinstance(cols, list) or not all(
                    isinstance(c, str) for c in cols
                ):
                    raise GrantTokenError(
                        f"'tables.{tbl_name}.columns' must be a list of strings"
                    )
            if "masks" in tbl_spec:
                masks = tbl_spec["masks"]
                if not isinstance(masks, dict) or not all(
                    isinstance(k, str) and isinstance(v, str)
                    for k, v in masks.items()
                ):
                    raise GrantTokenError(
                        f"'tables.{tbl_name}.masks' must be an object mapping strings to strings"
                    )
            if "row_filters" in tbl_spec:
                rfs = tbl_spec["row_filters"]
                if not isinstance(rfs, list):
                    raise GrantTokenError(
                        f"'tables.{tbl_name}.row_filters' must be a list"
                    )
                for rf in rfs:
                    if not isinstance(rf, dict):
                        raise GrantTokenError(
                            f"'tables.{tbl_name}.row_filters' entries must be JSON objects"
                        )
                    if not isinstance(rf.get("column"), str) or not isinstance(
                        rf.get("op"), str
                    ):
                        raise GrantTokenError(
                            f"'tables.{tbl_name}.row_filters' entries must have string 'column' and 'op'"
                        )
                    if not isinstance(rf.get("values"), list):
                        raise GrantTokenError(
                            f"'tables.{tbl_name}.row_filters' entries must have list 'values'"
                        )
            if "actions" in tbl_spec:
                actions = tbl_spec["actions"]
                if not isinstance(actions, list) or not all(
                    isinstance(a, str) for a in actions
                ):
                    raise GrantTokenError(
                        f"'tables.{tbl_name}.actions' must be a list of strings"
                    )


def _load_private_key(key: Any) -> ec.EllipticCurvePrivateKey:
    """Load an EC private key from instance, bytes, or PEM string."""
    if isinstance(key, ec.EllipticCurvePrivateKey):
        return key
    if isinstance(key, str):
        key = key.encode("utf-8")
    if isinstance(key, bytes):
        try:
            priv = serialization.load_pem_private_key(key, password=None)
            if isinstance(priv, ec.EllipticCurvePrivateKey):
                return priv
            raise GrantTokenError("Private key is not an EC key")
        except Exception as exc:
            raise GrantTokenError(f"Failed to load PEM private key: {exc}") from exc
    raise GrantTokenError("Unsupported private key type")


def _load_public_key(key: Any, kid: str) -> ec.EllipticCurvePublicKey:
    """Load an EC public key from instance, bytes, or PEM string."""
    if isinstance(key, ec.EllipticCurvePublicKey):
        pub = key
    elif isinstance(key, (str, bytes)):
        key_bytes = key.encode("utf-8") if isinstance(key, str) else key
        try:
            loaded = serialization.load_pem_public_key(key_bytes)
            if isinstance(loaded, ec.EllipticCurvePublicKey):
                pub = loaded
            else:
                raise GrantTokenError(f"Key '{kid}' is not an EC public key")
        except Exception as exc:
            raise GrantTokenError(f"Failed to load PEM public key for kid '{kid}': {exc}") from exc
    else:
        raise GrantTokenError(f"Unsupported key type for kid '{kid}'")

    if not isinstance(pub.curve, ec.SECP256R1):
        raise GrantTokenError(f"Key '{kid}' does not use SECP256R1 (P-256) curve")
    return pub


def sign_grant_token(claims: Mapping[str, Any], private_key: Any, *, kid: str) -> str:
    """Sign a grant claims dictionary as an ES256 compact JWS (JWT)."""
    priv_key = _load_private_key(private_key)
    header = {"alg": "ES256", "typ": "JWT", "kid": kid}
    header_json = json.dumps(header, separators=(",", ":")).encode("utf-8")
    payload_json = json.dumps(claims, separators=(",", ":")).encode("utf-8")

    header_b64 = _b64url_encode(header_json)
    payload_b64 = _b64url_encode(payload_json)
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")

    dss_sig = priv_key.sign(signing_input, ec.ECDSA(hashes.SHA256()))
    r, s = decode_dss_signature(dss_sig)
    raw_sig = r.to_bytes(32, "big") + s.to_bytes(32, "big")
    sig_b64 = _b64url_encode(raw_sig)

    return f"{header_b64}.{payload_b64}.{sig_b64}"


def _normalize_expected_issuers(issuer: str | Collection[str]) -> tuple[str, ...]:
    """Normalize an expected issuer string or non-empty collection of strings."""
    if isinstance(issuer, str):
        if not issuer.strip():
            raise GrantTokenError("Expected issuer must be a non-empty string")
        return (issuer,)
    if isinstance(issuer, Collection) and not isinstance(
        issuer, (bytes, bytearray, Mapping)
    ):
        cleaned: list[str] = []
        for item in issuer:
            if not isinstance(item, str) or not item.strip():
                raise GrantTokenError(
                    "Expected issuer entries must be non-empty strings"
                )
            cleaned.append(item)
        if not cleaned:
            raise GrantTokenError("Expected issuer collection must not be empty")
        return tuple(dict.fromkeys(cleaned))
    raise GrantTokenError("Expected issuer must be a string or collection of strings")


def verify_grant_token(
    token: str,
    public_keys: Mapping[str, Any],
    *,
    audience: str = "seeknal-serving",
    issuer: str | Collection[str] = "atlas-catalog",
    now: float | None = None,
    leeway_seconds: float = 5,
    max_lifetime_seconds: float = 300,
    require_grant_typ: bool = False,
) -> dict[str, Any]:
    """Verify an ES256 compact JWS grant token and return its claims dictionary."""
    if not isinstance(audience, str) or not audience.strip():
        raise GrantTokenError("Expected audience must be a non-empty string")
    expected_issuers = _normalize_expected_issuers(issuer)

    if not isinstance(token, str):
        raise GrantTokenError("Token must be a string")

    parts = token.split(".")
    if len(parts) != 3:
        raise GrantTokenError(f"Expected 3 segments in token, got {len(parts)}")

    header_b64, payload_b64, sig_b64 = parts

    # 1. Decode and validate header
    header_bytes = _b64url_decode(header_b64)
    try:
        header = json.loads(header_bytes.decode("utf-8"), object_pairs_hook=_unique_object)
    except Exception as exc:
        raise GrantTokenError("Invalid token header JSON") from exc

    if not isinstance(header, dict):
        raise GrantTokenError("Token header must be a JSON object")

    if "alg" not in header:
        raise GrantTokenError("Missing 'alg' in token header")
    if header["alg"] != "ES256":
        raise GrantTokenError("Unsupported algorithm, only ES256 permitted")

    typ = header.get("typ")
    if typ is not None and typ != "JWT":
        raise GrantTokenError("Unsupported token type, expected JWT")

    kid = header.get("kid")
    if not kid or not isinstance(kid, str):
        raise GrantTokenError("Missing or invalid 'kid' in token header")

    if kid not in public_keys:
        raise GrantTokenError("Unknown key ID")

    pub_key = _load_public_key(public_keys[kid], kid)

    # 2. Decode signature and verify
    raw_sig = _b64url_decode(sig_b64)
    if len(raw_sig) != 64:
        raise GrantTokenError(f"Signature must be exactly 64 bytes, got {len(raw_sig)}")

    r = int.from_bytes(raw_sig[:32], "big")
    s = int.from_bytes(raw_sig[32:], "big")
    try:
        dss_sig = encode_dss_signature(r, s)
    except Exception as exc:
        raise GrantTokenError("Invalid signature format") from exc

    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    try:
        pub_key.verify(dss_sig, signing_input, ec.ECDSA(hashes.SHA256()))
    except InvalidSignature:
        raise GrantTokenError("Invalid token signature")
    except Exception as exc:
        raise GrantTokenError(f"Signature verification failed: {exc}")

    # 3. Decode and validate payload
    payload_bytes = _b64url_decode(payload_b64)
    try:
        claims = json.loads(payload_bytes.decode("utf-8"), object_pairs_hook=_unique_object)
    except Exception as exc:
        raise GrantTokenError("Invalid token payload JSON") from exc

    if not isinstance(claims, dict):
        raise GrantTokenError("Token claims must be a JSON object")

    # 4. Validate claims
    # iss / aud check helper for attaching verified identity on post-signature errors
    iss = claims.get("iss")
    aud = claims.get("aud")
    iss_match = isinstance(iss, str) and iss in expected_issuers
    aud_match = False
    if isinstance(aud, str):
        aud_match = (aud == audience)
    elif isinstance(aud, (list, tuple)):
        aud_match = (audience in aud)
    trusted_origin = (iss_match and aud_match)

    if claims.get("typ") == "cancel" or header.get("typ") == "cancel":
        err = GrantTokenError("Cancel token cannot be used to run a query")
        raise _attach_verified_identity(err, claims) if trusted_origin else err

    if require_grant_typ and claims.get("typ") != "grant":
        err = GrantTokenError("Missing or invalid 'typ' claim, expected 'grant'")
        raise _attach_verified_identity(err, claims) if trusted_origin else err

    current_time = time.time() if now is None else float(now)

    # iss
    if not iss_match:
        expected_desc = (
            f"'{expected_issuers[0]}'"
            if len(expected_issuers) == 1
            else str(list(expected_issuers))
        )
        raise GrantTokenError(f"Invalid issuer '{iss}', expected {expected_desc}")

    # aud
    if not aud_match:
        raise GrantTokenError(f"Invalid audience '{aud}', expected '{audience}'")

    try:
        # iat
        if "iat" not in claims:
            raise GrantTokenError("Missing required 'iat' claim")
        iat = _parse_numeric_claim(claims["iat"], "iat")
        if iat > current_time + leeway_seconds:
            raise GrantTokenError("Token 'iat' is in the future beyond leeway")

        # exp
        if "exp" not in claims:
            raise GrantTokenError("Missing required 'exp' claim")
        exp = _parse_numeric_claim(claims["exp"], "exp")
        if exp < current_time - leeway_seconds:
            raise GrantExpiredError("Token has expired")

        if exp - iat > max_lifetime_seconds:
            raise GrantTokenError(
                f"Token lifetime of {exp - iat:.1f}s exceeds maximum {max_lifetime_seconds}s"
            )
        if exp < iat:
            raise GrantTokenError("Token 'exp' must not be before 'iat'")

        # nbf
        if "nbf" in claims:
            nbf = _parse_numeric_claim(claims["nbf"], "nbf")
            if nbf > current_time + leeway_seconds:
                raise GrantTokenError("Token is not yet valid ('nbf' is in the future)")

        # Structural claim types (max_rows, tables, string identifiers)
        _validate_grant_payload_types(claims)
    except GrantTokenError as exc:
        raise _attach_verified_identity(exc, claims)

    return claims


def sign_cancel_token(claims: Mapping[str, Any], private_key: Any, *, kid: str) -> str:
    """Sign a cancel token as an ES256 compact JWS."""
    payload = dict(claims)
    if "typ" not in payload:
        payload["typ"] = "cancel"
    return sign_grant_token(payload, private_key, kid=kid)


def verify_cancel_token(
    token: str,
    keys: Mapping[str, Any] | None = None,
    *,
    public_keys: Mapping[str, Any] | None = None,
    audience: str = "seeknal-serving",
    issuer: str | Collection[str] = "atlas-catalog",
    now: float | None = None,
    leeway_seconds: float = 5,
    max_lifetime_seconds: float = 60,
) -> dict[str, Any]:
    """Verify an ES256 compact JWS cancel token and return its claims dictionary."""
    if not isinstance(audience, str) or not audience.strip():
        raise GrantTokenError("Expected audience must be a non-empty string")
    expected_issuers = _normalize_expected_issuers(issuer)

    if not isinstance(token, str):
        raise GrantTokenError("Token must be a string")

    key_dict = keys if keys is not None else public_keys
    if key_dict is None:
        raise GrantTokenError("Missing public keys for token verification")

    parts = token.split(".")
    if len(parts) != 3:
        raise GrantTokenError(f"Expected 3 segments in token, got {len(parts)}")

    header_b64, payload_b64, sig_b64 = parts

    # 1. Decode and validate header
    header_bytes = _b64url_decode(header_b64)
    try:
        header = json.loads(header_bytes.decode("utf-8"), object_pairs_hook=_unique_object)
    except Exception as exc:
        raise GrantTokenError("Invalid token header JSON") from exc

    if not isinstance(header, dict):
        raise GrantTokenError("Token header must be a JSON object")

    if "alg" not in header:
        raise GrantTokenError("Missing 'alg' in token header")
    if header["alg"] != "ES256":
        raise GrantTokenError("Unsupported algorithm, only ES256 permitted")

    typ = header.get("typ")
    if typ is not None and typ not in ("JWT", "cancel"):
        raise GrantTokenError("Unsupported token type, expected JWT or cancel")

    kid = header.get("kid")
    if not kid or not isinstance(kid, str):
        raise GrantTokenError("Missing or invalid 'kid' in token header")

    if kid not in key_dict:
        raise GrantTokenError("Unknown key ID")

    pub_key = _load_public_key(key_dict[kid], kid)

    # 2. Decode signature and verify
    raw_sig = _b64url_decode(sig_b64)
    if len(raw_sig) != 64:
        raise GrantTokenError(f"Signature must be exactly 64 bytes, got {len(raw_sig)}")

    r = int.from_bytes(raw_sig[:32], "big")
    s = int.from_bytes(raw_sig[32:], "big")
    try:
        dss_sig = encode_dss_signature(r, s)
    except Exception as exc:
        raise GrantTokenError("Invalid signature format") from exc

    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    try:
        pub_key.verify(dss_sig, signing_input, ec.ECDSA(hashes.SHA256()))
    except InvalidSignature:
        raise GrantTokenError("Invalid token signature")
    except Exception as exc:
        raise GrantTokenError(f"Signature verification failed: {exc}")

    # 3. Decode and validate payload
    payload_bytes = _b64url_decode(payload_b64)
    try:
        claims = json.loads(payload_bytes.decode("utf-8"), object_pairs_hook=_unique_object)
    except Exception as exc:
        raise GrantTokenError("Invalid token payload JSON") from exc

    if not isinstance(claims, dict):
        raise GrantTokenError("Token claims must be a JSON object")

    # 4. Validate claims
    if claims.get("typ") != "cancel":
        raise GrantTokenError("Missing or invalid 'typ' claim, expected 'cancel'")

    current_time = time.time() if now is None else float(now)

    # iss
    iss = claims.get("iss")
    if not (isinstance(iss, str) and iss in expected_issuers):
        expected_desc = (
            f"'{expected_issuers[0]}'"
            if len(expected_issuers) == 1
            else str(list(expected_issuers))
        )
        raise GrantTokenError(f"Invalid issuer '{iss}', expected {expected_desc}")

    # aud
    aud = claims.get("aud")
    aud_match = False
    if isinstance(aud, str):
        aud_match = (aud == audience)
    elif isinstance(aud, (list, tuple)):
        aud_match = (audience in aud)
    if not aud_match:
        raise GrantTokenError(f"Invalid audience '{aud}', expected '{audience}'")

    try:
        # iat
        if "iat" not in claims:
            raise GrantTokenError("Missing required 'iat' claim")
        iat = _parse_numeric_claim(claims["iat"], "iat")
        if iat > current_time + leeway_seconds:
            raise GrantTokenError("Token 'iat' is in the future beyond leeway")

        # exp
        if "exp" not in claims:
            raise GrantTokenError("Missing required 'exp' claim")
        exp = _parse_numeric_claim(claims["exp"], "exp")
        if exp < current_time - leeway_seconds:
            raise GrantExpiredError("Token has expired")

        if exp - iat > max_lifetime_seconds:
            raise GrantTokenError(
                f"Token lifetime of {exp - iat:.1f}s exceeds maximum {max_lifetime_seconds}s"
            )
        if exp < iat:
            raise GrantTokenError("Token 'exp' must not be before 'iat'")

        # nbf
        if "nbf" in claims:
            nbf = _parse_numeric_claim(claims["nbf"], "nbf")
            if nbf > current_time + leeway_seconds:
                raise GrantTokenError("Token is not yet valid ('nbf' is in the future)")

        # jti
        jti = claims.get("jti")
        if not jti or not isinstance(jti, str):
            raise GrantTokenError("Missing or invalid 'jti' claim")

        # sub
        sub = claims.get("sub")
        if not sub or not isinstance(sub, str):
            raise GrantTokenError("Missing or invalid 'sub' claim")
    except GrantTokenError as exc:
        raise _attach_verified_identity(exc, claims)

    return claims
