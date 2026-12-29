"""Persisted Atlas connection config, so the CLI doesn't need 3 env vars per shell.

The integration needs three connection settings — the seeknal-api URL, the portal
URL, and the Keycloak issuer. Requiring them as environment variables in every shell
is error-prone (the recurring "not synced" / "session expired" confusion). This
module persists them once to ``~/.config/seeknal/atlas.json`` (override
``SEEKNAL_ATLAS_CONFIG_PATH``) and the ``*_from_env`` factories fall back to it.

Precedence everywhere is **environment variable > this config file > built-in
default**, so existing env-var users are unaffected. The file holds only *stable*
connection settings; tokens live separately in the credentials file. Reading never
raises: a missing or malformed file yields an empty config.
"""

from __future__ import annotations

import json
import os
import shlex
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlsplit

#: Default config location (override with ``SEEKNAL_ATLAS_CONFIG_PATH``).
_DEFAULT_CONFIG_PATH = "~/.config/seeknal/atlas.json"

#: Standard ATLAS deployment ports/realm used when deriving from a single host.
_DEFAULT_API_PORT = 8000
_DEFAULT_PORTAL_PORT = 4200
_DEFAULT_KEYCLOAK_PORT = 8080
_DEFAULT_REALM = "atlas"
_DEFAULT_CLIENT_ID = "seeknal-cli"


@dataclass(frozen=True)
class AtlasConfig:
    """The stable Atlas connection settings. Empty strings mean "not configured"."""

    api_url: str = ""
    portal_url: str = ""
    keycloak_issuer: str = ""
    oidc_client_id: str = ""
    #: Opt-in for runtime Atlas governance enforcement (``ATLAS_GOVERNANCE`` overrides).
    governance: bool = False
    #: Iceberg catalogs the user runs themselves; once an Atlas address is set, every other
    #: Iceberg catalog counts as Atlas (``SEEKNAL_OWN_ICEBERG_CATALOGS`` overrides).
    own_iceberg_catalogs: tuple[str, ...] = ()


def config_path() -> Path:
    """Resolve the Atlas config file path (env override, else the default)."""

    raw = os.getenv("SEEKNAL_ATLAS_CONFIG_PATH", "").strip() or _DEFAULT_CONFIG_PATH
    return Path(raw).expanduser()


def atlas_config() -> AtlasConfig:
    """Load the persisted Atlas config. Never raises — an absent/garbled file or a
    non-object payload yields an empty :class:`AtlasConfig`, preserving the env-var
    path."""

    try:
        data = json.loads(config_path().read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return AtlasConfig()
    if not isinstance(data, dict):
        return AtlasConfig()

    def _str(key: str) -> str:
        value = data.get(key)
        return value.strip() if isinstance(value, str) else ""

    return AtlasConfig(
        api_url=_str("api_url").rstrip("/"),
        portal_url=_str("portal_url").rstrip("/"),
        keycloak_issuer=_str("keycloak_issuer").rstrip("/"),
        oidc_client_id=_str("oidc_client_id"),
        governance=data.get("governance") is True,
        own_iceberg_catalogs=_catalog_list(data.get("own_iceberg_catalogs")),
    )


def _catalog_list(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        return ()
    return tuple(v.strip() for v in value if isinstance(v, str) and v.strip())


def catalog_address(value: str, *, scheme_port: bool) -> tuple[str, int | None]:
    """Host name and port of a catalog address, ``("", None)`` when it has no usable host.

    ``scheme_port`` fills in 80/443 from an ``http``/``https`` scheme when no port is
    given; an entry of the user's own list leaves it out, so it matches any port.
    """

    text = value.strip()
    try:
        parts = urlsplit(text if "//" in text else f"//{text}")
        port = parts.port
    except ValueError:
        return "", None
    if port is None and scheme_port:
        port = {"http": 80, "https": 443}.get(parts.scheme.lower())
    return (parts.hostname or "").lower().rstrip("."), port


def own_iceberg_catalogs() -> tuple[str, ...]:
    """The user's own Iceberg catalogs: ``SEEKNAL_OWN_ICEBERG_CATALOGS`` (comma-separated),
    else the saved config. A project's ``.env`` cannot set the variable."""

    raw = os.getenv("SEEKNAL_OWN_ICEBERG_CATALOGS", "").strip()
    if raw:
        return tuple(part.strip() for part in raw.split(",") if part.strip())
    return atlas_config().own_iceberg_catalogs


#: Variables that tell Seeknal where Atlas is. A project's ``.env`` cannot set any of them.
_ADDRESS_VARIABLES = (
    "ATLAS_API_URL",
    "ATLAS_PORTAL_URL",
    "SEEKNAL_API_URL",
    "ATLAS_CATALOG_URL",
)


#: Set by Seeknal Ask for code whose turn may not use Atlas rows, in place of the
#: address (``address``) or the login (``login``) it leaves out.
ATLAS_WITHHELD_VARIABLE = "SEEKNAL_ASK_ATLAS_WITHHELD"


def atlas_withheld() -> str:
    """What Seeknal Ask left out for this process: ``address``, ``login`` or ``""``.

    The local rules that depend on an Atlas address or login hold as if it was there.
    """
    return os.getenv(ATLAS_WITHHELD_VARIABLE, "").strip()


#: What is left out besides the saved config and login.
_WITHHELD_VARIABLES = frozenset(
    {
        *_ADDRESS_VARIABLES,
        "KEYCLOAK_ISSUER",
        "SEEKNAL_OIDC_CLIENT_ID",
        "ATLAS_API_TOKEN",
        "ATLAS_ASK_SESSION_TOKEN_FILE",
        "SEEKNAL_ATLAS_ASK_SESSION_TOKEN",
    }
)
#: Left out too, unless ``LAKEKEEPER_URI`` names a catalog of the user's own.
_WITHHELD_CATALOG_PREFIXES = ("LAKEKEEPER_", "KEYCLOAK_", "ATLAS_LAKEKEEPER_")


def left_out(name: str) -> bool:
    """Whether Seeknal Ask left the variable ``name`` out for this process, set or not."""
    from seeknal.utils.lakekeeper import lakekeeper_uri_from_env

    if not atlas_withheld():
        return False
    # The catalog address is still here only when the catalog settings were kept.
    return name in _WITHHELD_VARIABLES or (
        name.startswith(_WITHHELD_CATALOG_PREFIXES) and not lakekeeper_uri_from_env()
    )


def withhold_atlas(env: dict[str, str], folder: Path) -> None:
    """Leave the Atlas address, token and login out of ``env``, for a child process.

    ``folder`` is where the child looks for the saved config and login instead; it
    holds neither. Does nothing when Atlas is not set up.
    """
    from seeknal.integrations.atlas_governance import governance_enabled
    from seeknal.utils.lakekeeper import lakekeeper_uri_from_env

    if not atlas_address_configured():
        return
    names = set(_WITHHELD_VARIABLES)
    lakekeeper = lakekeeper_uri_from_env()
    if not lakekeeper or may_be_atlas_catalog(lakekeeper):
        names.update(name for name in env if name.startswith(_WITHHELD_CATALOG_PREFIXES))
    for name in names:
        env.pop(name, None)
    env[ATLAS_WITHHELD_VARIABLE] = "address" if _address_given() else "login"
    env["SEEKNAL_ATLAS_CONFIG_PATH"] = str(folder / "no-atlas" / "atlas.json")
    env["SEEKNAL_CREDENTIALS_PATH"] = str(folder / "no-atlas" / "credentials.json")
    # Settings of the saved config that do not say where Atlas is.
    env["SEEKNAL_OWN_ICEBERG_CATALOGS"] = ",".join(own_iceberg_catalogs())
    env["ATLAS_GOVERNANCE"] = "1" if governance_enabled() else "0"


def _address_in_environment() -> bool:
    return atlas_withheld() == "address" or any(
        os.getenv(name, "").strip() for name in _ADDRESS_VARIABLES
    )


def _address_given() -> bool:
    if _address_in_environment():
        return True
    saved = atlas_config()
    return bool(saved.api_url or saved.portal_url)


def _stored_login() -> bool:
    from seeknal.integrations.atlas_governance import credentials_path

    return atlas_withheld() == "login" or credentials_path().is_file()


def atlas_address_configured() -> bool:
    """Whether the user set an Atlas address, in their shell or their saved config,
    or has a stored Atlas login."""

    return _address_given() or _stored_login()


def refusal_wording() -> tuple[str, str]:
    """Why a local run leaves an Atlas source out, and the way out, for messages."""

    listed = atlas_config().own_iceberg_catalogs
    command = "`seeknal auth config set --own-iceberg-catalog <address>"
    if os.getenv("SEEKNAL_OWN_ICEBERG_CATALOGS", "").strip():
        own = (
            "If its catalog is your own, add it to SEEKNAL_OWN_ICEBERG_CATALOGS in your shell, "
            "which is used instead of the saved list."
        )
    elif listed:
        # Without a user name or password: an entry matches by host name and port only.
        kept = "".join(
            f" --own-iceberg-catalog {shlex.quote(entry.rpartition('@')[2])}" for entry in listed
        )
        own = (
            f"If its catalog is your own, list it with {command}{kept}`, "
            "which replaces the saved list."
        )
    else:
        own = f"If its catalog is your own, list it with {command}`."
    if not _address_given():
        if _stored_login():
            return (
                "while you are logged in to Atlas",
                f"{own} If you no longer use Atlas, run `seeknal auth logout`.",
            )
    elif not _address_in_environment():
        logout = " and run `seeknal auth logout`" if _stored_login() else ""
        own += (
            f" The Atlas address is saved in {config_path()}. "
            f"If you no longer use Atlas, delete that file{logout}."
        )
    return "once an Atlas address is set", own


def is_own_iceberg_catalog(catalog: str) -> bool:
    """Whether the user listed ``catalog`` as an Iceberg catalog they run themselves.

    An entry matches the catalog's host name, and its port when the entry gives one.
    """

    host, port = catalog_address(catalog, scheme_port=True)
    for entry in own_iceberg_catalogs():
        own_host, own_port = catalog_address(entry, scheme_port=False)
        if host and own_host == host and (own_port is None or own_port == port):
            return True
    return False


def iceberg_source_catalog(config: Mapping[str, Any]) -> str | None:
    """The catalog address of an Iceberg source's config, ``""`` when none is set, and
    ``None`` when the source is not an Iceberg source.

    The address is ``params.catalog_uri``, which includes the profile's
    ``source_defaults``, else ``LAKEKEEPER_URI``/``LAKEKEEPER_URL``.
    """

    from seeknal.utils.lakekeeper import lakekeeper_uri_from_env

    if str(config.get("source", "")).strip().lower() != "iceberg":
        return None
    params = config.get("params")
    catalog = params.get("catalog_uri") if isinstance(params, dict) else None
    return str(catalog or lakekeeper_uri_from_env() or "").strip()


def save_atlas_config(config: AtlasConfig) -> Path:
    """Persist ``config`` atomically (mode 0600 from creation). Returns the path."""

    path = config_path()
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    payload = {
        "api_url": config.api_url,
        "portal_url": config.portal_url,
        "keycloak_issuer": config.keycloak_issuer,
        "oidc_client_id": config.oidc_client_id,
        "governance": config.governance,
        "own_iceberg_catalogs": list(config.own_iceberg_catalogs),
    }
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=".atlas-", suffix=".tmp")
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, indent=2))
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    return path


def may_be_atlas_catalog(catalog: str) -> bool:
    """Whether an Iceberg catalog may be Atlas's: an Atlas address is set and the catalog
    is not one the user listed as their own. Atlas is often reached by an IP or an
    internal name, so its host name is not compared."""

    return atlas_address_configured() and not is_own_iceberg_catalog(catalog)


def _host_of(value: str) -> str:
    """Return the bare hostname from a URL or a ``host[:port]`` string."""

    if not value:
        return ""
    if "://" in value:
        return urlparse(value).hostname or ""
    # bare "host" or "host:port"
    return value.split("/")[0].split(":")[0]


def _api_from_host(host: str) -> str:
    """Build the API URL from a ``--host`` value, honoring an explicit scheme or port.

    ``atlas-dev`` → ``http://atlas-dev:8000`` (standard port); ``atlas:9000`` →
    ``http://atlas:9000`` (the given port is kept); ``https://atlas:8443`` is used
    verbatim. portal/keycloak still derive from the bare host (override them
    explicitly for non-standard ports).
    """

    if not host:
        return ""
    cleaned = host.rstrip("/")
    if "://" in cleaned:
        return cleaned
    if ":" in cleaned:  # host:port — honor the port the user gave
        return f"http://{cleaned}"
    return f"http://{cleaned}:{_DEFAULT_API_PORT}"


def derive_config(
    *,
    host: str = "",
    api_url: str = "",
    portal_url: str = "",
    keycloak_issuer: str = "",
    realm: str = _DEFAULT_REALM,
    oidc_client_id: str = "",
) -> AtlasConfig:
    """Build a full :class:`AtlasConfig` from a single ``host`` (or ``api_url``).

    Any explicit ``portal_url``/``keycloak_issuer`` wins; otherwise they are derived
    from the host using the standard ATLAS ports (api 8000, portal 4200, keycloak
    8080 + realm), with ``https`` when the given address has it. This is what powers
    ``seeknal auth config set --host atlas-dev``.
    """

    base_host = _host_of(host or api_url)
    typed = host if "://" in host else api_url
    scheme = "https" if typed.lower().startswith("https://") else "http"
    resolved_api = api_url.rstrip("/") or _api_from_host(host)
    resolved_portal = portal_url.rstrip("/") or (
        f"{scheme}://{base_host}:{_DEFAULT_PORTAL_PORT}" if base_host else ""
    )
    resolved_keycloak = keycloak_issuer.rstrip("/") or (
        f"{scheme}://{base_host}:{_DEFAULT_KEYCLOAK_PORT}/realms/{realm or _DEFAULT_REALM}"
        if base_host
        else ""
    )
    return AtlasConfig(
        api_url=resolved_api,
        portal_url=resolved_portal,
        keycloak_issuer=resolved_keycloak,
        oidc_client_id=oidc_client_id.strip() or _DEFAULT_CLIENT_ID,
    )
