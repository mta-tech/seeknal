"""Synthetic Serving v1 grant vectors with a fixed clock and a per-module test key."""

import json

import pytest
from cryptography.hazmat.primitives.asymmetric import ec

from seeknal.runtime import grant_crypto as grants


@pytest.fixture(scope="module")
def key():
    return ec.generate_private_key(ec.SECP256R1())


@pytest.fixture
def claims():
    return {
        "sub": "analyst@example.com",
        "ws": "analytics",
        "jti": "grant-abc-123",
        "iss": "atlas-catalog",
        "aud": "seeknal-serving",
        "iat": 1000,
        "exp": 1060,
        "sql_sha256": "dummy_sha256",
        "max_rows": 1000,
        "tables": {
            "claims.claim": {
                "columns": ["claim_id", "amount"],
                "masks": {},
                "row_filters": [],
                "actions": ["select"],
            }
        },
    }


def verify(key, claims, *, cancel=False, **options):
    sign = grants.sign_cancel_token if cancel else grants.sign_grant_token
    check = grants.verify_cancel_token if cancel else grants.verify_grant_token
    token = sign(claims, key, kid="test")
    return check(token, {"test": key.public_key()}, now=1000, **options)


@pytest.mark.parametrize("limit", [1, 2_147_483_647])
def test_valid_boundaries(key, claims, limit):
    claims.update(
        max_rows=limit,
        execution_timeout_seconds=300,
        act={"sub": "app", "typ": "service"},
    )
    assert verify(key, claims) == claims


@pytest.mark.parametrize(
    "changes",
    [
        {"sub": 1},
        {"ws": []},
        {"jti": None},
        {"sql_sha256": False},
        {"max_rows": 0},
        {"max_rows": 1.5},
        {"max_rows": True},
        {"max_rows": 2_147_483_648},
        {"execution_timeout_seconds": 0},
        {"execution_timeout_seconds": 301},
        {"execution_timeout_seconds": float("inf")},
        {"iat": True},
        {"exp": float("nan")},
        {"act": []},
        {"act": {"sub": "", "typ": "service"}},
        {"act": {"sub": "app", "typ": "service", "other": True}},
        {"tables": []},
        {"tables": {"": {}}},
        {"tables": {"t": None}},
        {"tables": {"t": {"columns": [1]}}},
        {"tables": {"t": {"masks": {"x": 1}}}},
        {"tables": {"t": {"actions": "select"}}},
        {"tables": {"t": {"row_filters": [{"column": "x", "op": "in", "values": 1}]}}},
    ],
)
def test_invalid_grant_fields(key, claims, changes):
    with pytest.raises(grants.GrantTokenError) as error:
        verify(key, claims | changes)
    assert error.value.code == "grant_invalid"


@pytest.mark.parametrize("cancel", [False, True])
def test_expected_origins(key, claims, cancel):
    issuers = ("other", "atlas-catalog", "other")
    assert verify(key, claims, cancel=cancel, issuer=issuers)["iss"] == claims["iss"]
    for issuer in (
        ["other"],
        [],
        ["atlas-catalog", ""],
        {"atlas-catalog": 1},
        b"issuer",
    ):
        with pytest.raises(grants.GrantTokenError):
            verify(key, claims, cancel=cancel, issuer=issuer)
    with pytest.raises(grants.GrantTokenError):
        verify(key, claims | {"aud": " "}, cancel=cancel, audience=" ")


@pytest.mark.parametrize("cancel", [False, True])
@pytest.mark.parametrize("field", ['"alg":"ES256"', '"actions":["select"]'])
def test_duplicate_header_or_nested_payload_key(
    key, claims, cancel, field, monkeypatch
):
    # Serialize the duplicate before signing so the signature covers the exact input.
    dumps = json.dumps

    def with_duplicate(*args, **kwargs):
        return dumps(*args, **kwargs).replace(field, f"{field},{field}")

    monkeypatch.setattr(json, "dumps", with_duplicate)
    with pytest.raises(grants.GrantTokenError, match="JSON"):
        verify(key, claims, cancel=cancel)


def test_error_categories(key, claims):
    assert issubclass(grants.GrantTokenError, ValueError)
    assert grants.GrantTokenError(code="custom").code == "custom"
    with pytest.raises(grants.GrantExpiredError) as error:
        verify(key, claims | {"iat": 900, "exp": 960})
    assert error.value.code == "grant_expired"


@pytest.mark.parametrize("claim", ["iat", "exp", "nbf", "max_rows"])
@pytest.mark.parametrize(
    "value", [float("nan"), float("inf"), float("-inf"), True, False, "1000"]
)
def test_numeric_claim_types(key, claims, claim, value):
    with pytest.raises(grants.GrantTokenError, match=claim):
        verify(key, claims | {claim: value})
