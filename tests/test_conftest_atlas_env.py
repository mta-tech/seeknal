"""The suite does not depend on Atlas settings in the developer's shell."""

from __future__ import annotations

import os

import pytest

from seeknal.integrations.atlas_config import _ADDRESS_VARIABLES, atlas_address_configured


@pytest.fixture(scope="module", autouse=True)
def developer_shell():
    """Set the variables before the per-test fixtures of conftest.py run."""
    with pytest.MonkeyPatch.context() as patch:
        for name in _ADDRESS_VARIABLES:
            patch.setenv(name, "https://atlas.example.test")
        yield


def test_no_atlas_address_reaches_a_test():
    assert [name for name in _ADDRESS_VARIABLES if name in os.environ] == []
    assert not atlas_address_configured()
