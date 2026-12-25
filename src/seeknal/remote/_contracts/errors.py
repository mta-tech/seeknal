"""Contract error definitions."""


class ContractError(ValueError):
    """Exception raised for contract violations."""

    def __init__(self, code: str, detail: str = ""):
        message = f"{code}: {detail}" if detail else code
        super().__init__(message)
        self.code = code
        self.detail = detail
