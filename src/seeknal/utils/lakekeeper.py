"""Lakekeeper catalog URI lookup from environment variables."""

import os

from seeknal.utils.project_env import user_holds

# LAKEKEEPER_URI is canonical (materialization, profiles.yml templates).
# LAKEKEEPER_URL is accepted as an alias: the Iceberg source, REPL, dry-run and
# getting-started docs historically used it.
LAKEKEEPER_URI_ENV_VARS = ("LAKEKEEPER_URI", "LAKEKEEPER_URL")


def may_receive_token(uri: str) -> bool:
    """True unless *uri* would receive a token made with the user's own secret.

    That token goes only to the catalog the user set. A project cannot set these
    variables while the user holds the secret.
    """

    def plain(address: str) -> str:
        return address.strip().rstrip("/").removesuffix("/catalog")

    if not user_holds("KEYCLOAK_CLIENT_SECRET"):
        return True
    return bool(uri) and plain(uri) in {
        plain(os.environ.get(name, "")) for name in LAKEKEEPER_URI_ENV_VARS
    }


TOKEN_WITHHELD = (
    "Iceberg: this project names a catalog that is not your LAKEKEEPER_URI, so your Keycloak "
    "token is not sent to it. To allow it, set LAKEKEEPER_URI to this catalog in your own shell"
)


def lakekeeper_uri_from_env(default: str = "") -> str:
    """Return the Lakekeeper catalog URI from the environment.

    Checks ``LAKEKEEPER_URI`` first, then ``LAKEKEEPER_URL``. Empty or
    whitespace-only values are treated as unset.

    Args:
        default: Value returned when neither variable is set.

    Returns:
        The catalog URI, or ``default``.
    """
    for name in LAKEKEEPER_URI_ENV_VARS:
        value = os.environ.get(name, "").strip()
        if value:
            return value
    return default
