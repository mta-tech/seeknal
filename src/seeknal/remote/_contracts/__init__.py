"""Remote run contracts package.

These modules are vendored from the Atlas remote-run contracts.
"""

from .errors import ContractError

CONTRACT_VERSION = "remote-run/v1"

__all__ = ["CONTRACT_VERSION", "ContractError"]
