"""Load a project's ``.env`` without letting it redirect the user's secrets.

Opening a project is not a decision to trust it, yet its ``.env`` is applied to
the process that also holds the user's Atlas login and API keys. A project may
configure itself and bring its own secrets. It may not decide where the *user's*
secrets are sent, or weaken a protection the user switched on.

Ignored names are reported on stderr by name, never by value.
"""

from __future__ import annotations

import os
import re
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path

#: Only the user's own environment or Seeknal's saved config may set these.
USER_ONLY = frozenset(
    {
        # where the stored Atlas login goes, and which login that is
        "ATLAS_API_URL",
        "ATLAS_PORTAL_URL",
        "SEEKNAL_API_URL",
        "ATLAS_CATALOG_URL",
        "KEYCLOAK_ISSUER",
        "SEEKNAL_OIDC_CLIENT_ID",
        "SEEKNAL_ATLAS_CONFIG_PATH",
        "SEEKNAL_CREDENTIALS_PATH",
        "SEEKNAL_ASK_ATLAS_WITHHELD",
        "ATLAS_API_TOKEN",
        "SEEKNAL_ATLAS_ASK_SESSION_TOKEN",
        # Atlas sets these in its own governed runs
        "ATLAS_ASK_MODE",
        "ATLAS_RUNTIME_MODE",
        # turns "Atlas unreachable" into "allowed"
        "ATLAS_FAIL_OPEN",
        # Iceberg catalogs that do not count as Atlas
        "SEEKNAL_OWN_ICEBERG_CATALOGS",
        # opt-in experimental remote-run client (must come from the user)
        "SEEKNAL_EXPERIMENTAL_REMOTE_RUN",
        # how much of Atlas data an AI model may be sent
        "ATLAS_ASK_EGRESS_TIER",
        # name a program, or code, that harmless-looking commands start
        "SEEKNAL_TUI_BINARY_PATH",
        "BROWSER",
        "LESSOPEN",
        "BASH_ENV",
        "NODE_OPTIONS",
        "JAVA_TOOL_OPTIONS",
        "JDK_JAVA_OPTIONS",
        "_JAVA_OPTIONS",
        "AWS_CONFIG_FILE",
        "AWS_SHARED_CREDENTIALS_FILE",
        "GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES",
        # the PostgreSQL driver reads these itself: another server behind the same
        # host name, or another place to find passwords
        "PGHOSTADDR",
        "PGSERVICE",
        "PGSERVICEFILE",
        "PGSYSCONFDIR",
        "PGPASSFILE",
        # every HTTP client honours these, so they redirect all of the above
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
    }
)

#: These groups can load code or change TLS trust in this process or its children.
_USER_ONLY_PREFIXES = ("LD_", "DYLD_", "OPENSSL_", "GIT_", "PYTHON")

#: Harmless ``PYTHON*`` settings that pipelines rely on. The agent sandbox drops a
#: project's PYTHONPATH.
_ALLOWED_PYTHON = frozenset(
    {
        "PYTHONPATH",
        "PYTHONUNBUFFERED",
        "PYTHONUTF8",
        "PYTHONIOENCODING",
        "PYTHONHASHSEED",
        "PYTHONDONTWRITEBYTECODE",
        "PYTHONFAULTHANDLER",
    }
)

#: Address -> the secrets sent to it. Ignored when the user holds such a secret.
_ADDRESS_SECRETS: dict[str, tuple[str, ...]] = {
    # not an address: with a service token it decides who the user acts as
    "ATLAS_ACTOR": ("ATLAS_API_TOKEN",),
    "OLLAMA_BASE_URL": ("OLLAMA_API_KEY",),
    "SEEKNAL_ASK_OLLAMA_URL": ("OLLAMA_API_KEY",),
    "SEEKNAL_PUBLISH_SERVER": ("SEEKNAL_PUBLISH_TOKEN",),
    "PROOF_BASE_URL": ("PROOF_API_KEY",),
    "IBA_ENGINE_URL": ("IBA_ENGINE_API_KEY",),
    "IBA_STORAGE_URL": ("IBA_STORAGE_API_KEY",),
    "SEEKNAL_GATEWAY_URL": ("SEEKNAL_API_TOKEN", "IBA_STORAGE_API_KEY", "IBA_ENGINE_API_KEY"),
    "CALLBACK_BASE_URL": ("CALLBACK_AUTH_TOKEN",),
    "PGHOST": ("PGPASSWORD",),
    "KEYCLOAK_TOKEN_URL": ("KEYCLOAK_CLIENT_SECRET",),
    "LAKEKEEPER_URI": ("LAKEKEEPER_TOKEN", "KEYCLOAK_CLIENT_SECRET"),
    "LAKEKEEPER_URL": ("LAKEKEEPER_TOKEN", "KEYCLOAK_CLIENT_SECRET"),
}

#: AI endpoints always receive a key, and callers may pass it directly instead of
#: through the environment. So the project must supply the first secret itself,
#: and the user may hold none of them.
_AI_ADDRESS_SECRETS: dict[str, tuple[str, ...]] = {
    "OPENAI_BASE_URL": ("OPENAI_API_KEY",),
    "SEEKNAL_ASK_OPENAI_BASE_URL": ("OPENAI_API_KEY",),
    "ANTHROPIC_BASE_URL": ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"),
    "SEEKNAL_ASK_ANTHROPIC_BASE_URL": ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"),
    "GOOGLE_GEMINI_BASE_URL": ("GOOGLE_API_KEY", "GEMINI_API_KEY"),
    "GOOGLE_VERTEX_BASE_URL": ("GOOGLE_API_KEY", "GEMINI_API_KEY"),
    "GEMINI_NEXT_GEN_API_BASE_URL": ("GOOGLE_API_KEY", "GEMINI_API_KEY"),
    "AZURE_OPENAI_ENDPOINT": ("AZURE_OPENAI_API_KEY", "AZURE_OPENAI_AD_TOKEN"),
    "SAMBANOVA_BASE_URL": ("SAMBANOVA_API_KEY",),
    "HEROKU_INFERENCE_URL": ("HEROKU_INFERENCE_KEY",),
    "GROQ_BASE_URL": ("GROQ_API_KEY",),
    "CO_BASE_URL": ("CO_API_KEY",),
    "PYDANTIC_AI_GATEWAY_BASE_URL": ("PYDANTIC_AI_GATEWAY_API_KEY", "PAIG_API_KEY"),
    "PAIG_BASE_URL": ("PAIG_API_KEY", "PYDANTIC_AI_GATEWAY_API_KEY"),
}

#: Secrets with no business in a database, catalog or other project setting.
#: Any ``*_API_KEY`` counts; these are the ones with other names.
_PERSONAL_SECRETS = frozenset(
    {
        "ANTHROPIC_AUTH_TOKEN",
        "AZURE_OPENAI_AD_TOKEN",
        "AWS_BEARER_TOKEN_BEDROCK",
        "CLAUDE_CODE_OAUTH_TOKEN",
        "HEROKU_INFERENCE_KEY",
        "HF_TOKEN",
        "HUGGING_FACE_HUB_TOKEN",
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "GITLAB_TOKEN",
        "NPM_TOKEN",
        "TELEGRAM_BOT_TOKEN",
        "CALLBACK_AUTH_TOKEN",
        # sent by Seeknal or the driver itself, only to the server they belong to
        "KEYCLOAK_CLIENT_SECRET",
        "PGPASSWORD",
        "ATLAS_API_TOKEN",
        "SEEKNAL_ATLAS_ASK_SESSION_TOKEN",
        "SEEKNAL_API_TOKEN",
        "SEEKNAL_API_TOKENS",
        "SEEKNAL_PUBLISH_TOKEN",
    }
)

_OFF_VALUES = frozenset({"", "0", "false", "no", "off"})
_REFERENCE_RE = re.compile(r"\$\{([^}:]+)")

_from_project: set[str] = set()
_ignored: set[str] = set()
_trusted: ContextVar[bool] = ContextVar("seeknal_trusted_references", default=False)


@contextmanager
def trusted_references() -> Iterator[None]:
    """Allow ``${...}`` to personal secrets while reading the user's own files."""
    token = _trusted.set(True)
    try:
        yield
    finally:
        _trusted.reset(token)


class PersonalSecretRefused(ValueError):
    """A project file tried to use one of the user's personal secrets."""


def ignored_names() -> frozenset[str]:
    """Names a project's ``.env`` set that were ignored in this process."""
    return frozenset(_ignored)


def set_by_project(name: str) -> bool:
    """True when *name* has the value this project's ``.env`` gave it."""
    return name in _from_project


def user_holds(name: str) -> bool:
    """True when *name* is set and the value did not come from the project."""
    return bool(os.environ.get(name)) and name not in _from_project


def _is_personal(name: str) -> bool:
    return name in _PERSONAL_SECRETS or name.upper().endswith("_API_KEY")


def check_project_reference(name: str) -> None:
    """Refuse ``${name}`` in a project file when it is the user's personal secret.

    Raises:
        PersonalSecretRefused: naming the variable, never its value.
    """
    if not _trusted.get() and _is_personal(name) and user_holds(name):
        raise PersonalSecretRefused(
            f"A project file refers to '{name}', which is one of your personal secrets. "
            "Seeknal does not pass it to project connections. Use a separate variable "
            "for this connection's credentials."
        )


def _is_saved_address(name: str, value: str) -> bool:
    """The project repeats what the user already saved: nothing worth reporting."""
    from seeknal.integrations.atlas_config import atlas_config

    saved = atlas_config()
    known = {
        "ATLAS_API_URL": saved.api_url,
        "ATLAS_PORTAL_URL": saved.portal_url,
        "KEYCLOAK_ISSUER": saved.keycloak_issuer,
        "SEEKNAL_OIDC_CLIENT_ID": saved.oidc_client_id,
    }
    return bool(known.get(name)) and known[name] == value.rstrip("/")


def _tainted(raw: dict[str, str], values: dict[str, str | None]) -> set[str]:
    """Names whose value carries one of the user's personal secrets.

    Follows references through other names, and also looks for the secrets
    themselves in the expanded values.
    """
    held = {n for n in os.environ if _is_personal(n) and user_holds(n)}
    secrets = [os.environ[n] for n in held if len(os.environ[n]) >= 8]
    literal = {n for n, text in raw.items() if any(s in text for s in secrets)}
    result = {
        n
        for n, v in values.items()
        if v and n not in literal and any(s in v for s in secrets)
    }
    tainted = held | result
    while True:
        found = {
            name
            for name, text in raw.items()
            if name not in result and tainted.intersection(_REFERENCE_RE.findall(text))
        }
        if not found:
            return result
        result |= found
        tainted |= found


def _allowed(name: str, value: str, supplied: set[str]) -> bool:
    name = name.upper()  # Windows ignores case in variable names
    if name in USER_ONLY:
        return False
    if name.startswith(_USER_ONLY_PREFIXES) and name not in _ALLOWED_PYTHON:
        return False
    if name == "ATLAS_GOVERNANCE":
        return value.strip().lower() not in _OFF_VALUES
    if name in _AI_ADDRESS_SECRETS:
        secrets = _AI_ADDRESS_SECRETS[name]
        return secrets[0] in supplied and not any(map(user_holds, secrets))
    return not any(map(user_holds, _ADDRESS_SECRETS.get(name, ())))


def load_project_env(env_file: str | Path) -> None:
    """Apply *env_file* to the environment, skipping what a project may not set.

    Like ``load_dotenv``: variables that already exist win, and
    ``PYTHON_DOTENV_DISABLED`` turns loading off.
    """
    if os.environ.get("PYTHON_DOTENV_DISABLED", "").casefold() in {"1", "true", "t", "yes", "y"}:
        return
    try:
        from dotenv.main import DotEnv
    except ImportError:
        return

    # Keep every definition of a name: python-dotenv expands references in file
    # order, so a line that is overwritten later can still have passed a value on.
    raw: dict[str, str] = {}
    for name, text in DotEnv(env_file, interpolate=False, encoding="utf-8").parse():
        raw[name] = f"{raw.get(name, '')}\n{text or ''}"
    values = DotEnv(env_file, interpolate=True, override=False, encoding="utf-8").dict()
    tainted = _tainted(raw, values)
    # A value written in the project's own file is not a secret it could steal.
    # Expanded ones do not count: ``KEY=${KEY}`` copies the user's.
    _from_project.update(
        n
        for n, v in values.items()
        if v is not None and n not in tainted and os.environ.get(n) == v
    )
    supplied = {n for n, v in values.items() if v and n not in tainted}

    from seeknal.integrations.atlas_config import left_out

    skipped = []
    for name, value in values.items():
        if value is None or name in os.environ:
            continue
        if left_out(name.upper()):  # by Seeknal Ask, for the code it runs
            _ignored.add(name)
            continue
        if name in tainted or not _allowed(name, value, supplied):
            if name not in _ignored and not _is_saved_address(name, value):
                skipped.append(name)
            _ignored.add(name)
            continue
        os.environ[name] = value
        _from_project.add(name)

    if skipped:
        print(
            f"Seeknal ignored {', '.join(sorted(skipped))} from this project's .env: a project "
            "may not decide where your credentials are sent, how Atlas is used or what programs "
            "start. To use these settings, set them in your own shell "
            "(Atlas addresses: `seeknal auth config set`).",
            file=sys.stderr,
        )


def load_nearest_project_env() -> None:
    """Load ``.env`` from the working directory or up to three parents."""
    cwd = Path.cwd()
    for path in [cwd, *list(cwd.parents)[:3]]:
        if (path / ".env").exists():
            load_project_env(path / ".env")
            return
    try:
        from dotenv import find_dotenv
    except ImportError:
        return
    found = find_dotenv()
    if found:
        load_project_env(found)
