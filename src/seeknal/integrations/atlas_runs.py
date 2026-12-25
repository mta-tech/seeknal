"""Authenticated client for Atlas run inspection and cancellation."""

from __future__ import annotations

import json
import os
import ipaddress
import re
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from typing import Any, Callable
from urllib.parse import urlsplit

import httpx

from seeknal.integrations.atlas_client import AtlasContractConfig
from seeknal.integrations.atlas_config import atlas_config
from seeknal.integrations.atlas_governance import (
    refresh_access_token,
    user_token_from_credentials,
)
from seeknal.remote._contracts.events import ULID_PATTERN
from seeknal.remote._contracts.bundle import bundle_sha256, validate_manifest
from seeknal.remote._contracts.run_options import ENV_PATTERN, PROJECT_PATTERN
from seeknal.remote._contracts.plan import plan_sha256, validate_plan
from seeknal.remote._contracts.release import check_release_binding
from seeknal.remote._contracts.run_options import run_options_sha256, validate_run_options
from seeknal.remote.compile import CompileError
from seeknal.remote.run_check import RunCheckRequest

_STATUSES = frozenset({
    "submitted", "granted", "starting", "running", "succeeded", "failed",
    "cancelled", "denied", "timed_out", "lost",
})
_GRANT_JTI = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")

EXPERIMENTAL_REMOTE_RUN_ENV = "SEEKNAL_EXPERIMENTAL_REMOTE_RUN"
_EXPERIMENTAL_TRUTHY = frozenset({"1", "true", "yes", "on"})
EXPERIMENTAL_REMOTE_RUN_MESSAGE = (
    "Remote runs are experimental. Set SEEKNAL_EXPERIMENTAL_REMOTE_RUN=1 to try them."
)
REMOTE_RUN_UNAVAILABLE_MESSAGE = "This Atlas does not offer remote runs yet."
PORTAL_CONFIG_ADVICE = (
    "Set ATLAS_PORTAL_URL=https://... (takes precedence over saved config) "
    "or run `seeknal auth config set --api-url <Atlas API URL> --portal-url https://...`."
)
PORTAL_NOT_CONFIGURED_ERROR = f"Atlas portal is not configured. {PORTAL_CONFIG_ADVICE}"
PORTAL_HTTPS_ERROR = (
    f"Atlas portal must be an HTTPS address (HTTP is allowed only on localhost). {PORTAL_CONFIG_ADVICE}"
)


def experimental_remote_run_enabled() -> bool:
    """Return True when the user opted into the experimental remote-run client."""
    return os.getenv(EXPERIMENTAL_REMOTE_RUN_ENV, "").strip().casefold() in _EXPERIMENTAL_TRUTHY


class RunClientError(Exception):
    """A safe, user-facing run client error."""


class RemoteRunUnavailable(RunClientError):
    """The configured Atlas portal does not serve the remote-run API."""

    def __init__(self, message: str = REMOTE_RUN_UNAVAILABLE_MESSAGE) -> None:
        super().__init__(message)


def _is_proxy_auth_backstop(response: httpx.Response, *, streamed: bool = False) -> bool:
    """True when Atlas's sign-in proxy rejected an unknown runtime route."""
    try:
        if streamed:
            raw = b""
            for chunk in response.iter_bytes():
                raw += chunk
                if len(raw) > 4096:
                    return False
            body = json.loads(raw)
        else:
            body = response.json()
    except (ValueError, UnicodeError, httpx.HTTPError):
        return False
    return isinstance(body, dict) and body.get("code") == "UNAUTHORIZED"


class RunSubmitOutcomeUnknown(RunClientError):
    """Submission may have reached Atlas and must not be replayed blindly."""

    def __init__(self) -> None:
        super().__init__("Submission outcome is unknown. Inspect Atlas runs before retrying.")


@dataclass(frozen=True)
class CheckDenial:
    """A bounded denial category, without untrusted resource text."""

    resource_type: str
    action: str
    reason: str


class RunCheckDenied(RunClientError):
    def __init__(self, denials: tuple[CheckDenial, ...]) -> None:
        super().__init__("Atlas denied the run check.")
        self.denials = denials


def _check_denials(value: Any) -> tuple[CheckDenial, ...]:
    if not isinstance(value, list) or not 1 <= len(value) <= 2000:
        return ()
    allowed_reasons = {
        "can_select", "masked_column", "can_insert", "can_create_table",
        "can_insert_or_create_table", "can_use", "connection_authz_unavailable",
    }
    result = []
    for item in value:
        if not isinstance(item, dict):
            return ()
        resource_type = "table" if "table" in item and "connection" not in item else (
            "connection" if "connection" in item and "table" not in item else ""
        )
        action = item.get("action")
        reason = item.get("reason")
        if isinstance(reason, str) and reason.startswith("masked_column:"):
            reason = "masked_column"
        if (
            not resource_type or action not in ("read", "write", "use")
            or not isinstance(reason, str) or reason not in allowed_reasons
        ):
            return ()
        result.append(CheckDenial(resource_type, action, reason))
    return tuple(result)


def _portal_origin(value: str) -> str:
    """Validate the bearer destination before resolving or sending credentials."""
    message = PORTAL_HTTPS_ERROR
    if (
        not isinstance(value, str) or not value or value != value.strip()
        or any(ord(char) <= 32 or ord(char) == 127 for char in value)
        or any(char in value for char in "\\?#%")
    ):
        raise RunClientError(message)
    try:
        parsed = urlsplit(value)
        host = parsed.hostname
        port = parsed.port
        if (
            parsed.scheme not in ("http", "https") or not parsed.netloc or not host
            or "@" in parsed.netloc or parsed.netloc.endswith(":")
            or not re.fullmatch(
                r"(?:\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9.-]+)(?::[0-9]+)?",
                parsed.netloc,
            )
            or parsed.path not in ("", "/") or (port is not None and not 1 <= port <= 65535)
        ):
            raise ValueError
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            address = None
            labels = host.split(".")
            if len(host) > 253 or any(
                not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", label)
                for label in labels
            ):
                raise ValueError
        if parsed.scheme == "http" and not (
            host.lower() == "localhost" or (address is not None and address.is_loopback)
        ):
            raise ValueError
    except ValueError:
        raise RunClientError(message) from None
    return value.rstrip("/")


def validate_run_id(run_id: str) -> None:
    if not isinstance(run_id, str) or not ULID_PATTERN.fullmatch(run_id):
        raise RunClientError("Run ID must be a valid uppercase ULID.")


def validate_cancel_reason(reason: str) -> None:
    try:
        length = len(reason.encode("utf-16-le")) // 2
    except (AttributeError, UnicodeError):
        length = 0
    if not 1 <= length <= 1024:
        raise RunClientError("Cancellation reason must be 1 to 1024 characters.")


class AtlasRunsClient:
    """Use the caller's Atlas bearer identity; never retry uncertain requests."""

    def __init__(
        self,
        config: AtlasContractConfig,
        *,
        client: httpx.Client | None = None,
        token_refresher: Callable[[], str | None] | None = None,
        allow_refresh: bool = False,
    ) -> None:
        self._config = config
        self._base_url = _portal_origin(config.base_url)
        self._client = client
        self._token = config.token
        self._known_tokens = {config.token} if isinstance(config.token, str) and config.token else set()
        self._token_refresher = token_refresher or refresh_access_token
        self._allow_refresh = allow_refresh
        self._remote_api_confirmed = False

    def _send(
        self, method: str, path: str, *, payload: dict[str, Any] | None = None,
        cancellation: bool = False, content: bytes | None = None,
        bundle_digest: str | None = None, allow_check_denial: bool = False,
        submission: bool = False, timeout_seconds: float | None = None,
        not_found_message: str | None = None,
    ) -> httpx.Response:
        if not self._token or not self._token.strip():
            raise RunClientError("Atlas authentication is required. Run 'seeknal auth login'.")
        refreshed = False
        while True:
            try:
                kwargs: dict[str, Any] = {
                    "headers": {"Authorization": f"Bearer {self._token}"},
                    "timeout": self._config.timeout_seconds if timeout_seconds is None else timeout_seconds,
                    "follow_redirects": False,
                }
                if payload is not None:
                    kwargs["json"] = payload
                if content is not None:
                    kwargs["content"] = content
                    kwargs["headers"].update({
                        "Content-Type": "application/octet-stream",
                        "X-Bundle-Sha256": bundle_digest,
                    })
                if self._client is None:
                    response = httpx.request(
                        method, f"{self._base_url}{path}",
                        trust_env=urlsplit(self._base_url).scheme != "http", **kwargs,
                    )
                else:
                    response = self._client.request(method, f"{self._base_url}{path}", **kwargs)
            except (httpx.HTTPError, httpx.InvalidURL, ValueError, OSError):
                if submission:
                    raise RunSubmitOutcomeUnknown() from None
                if cancellation:
                    raise RunClientError("Atlas is unavailable; cancellation outcome is unknown. Check status before retrying.") from None
                raise RunClientError("Atlas is unavailable. Try again later.") from None

            is_runtime_path = path.startswith("/api/runtime/v1/")
            if submission:
                if response.status_code == 403:
                    if is_runtime_path:
                        self._remote_api_confirmed = True
                    return response
                if is_runtime_path and response.status_code in (404, 405, 501):
                    raise RemoteRunUnavailable()
                if response.status_code != 202:
                    raise RunSubmitOutcomeUnknown()
                if is_runtime_path:
                    self._remote_api_confirmed = True
                return response
            if response.status_code == 401:
                if self._allow_refresh and not refreshed:
                    refreshed = True
                    try:
                        new_token = self._token_refresher()
                    except Exception:
                        new_token = None
                    if isinstance(new_token, str) and new_token.strip():
                        self._token = new_token
                        self._known_tokens.add(new_token)
                        continue
                if is_runtime_path and _is_proxy_auth_backstop(response):
                    raise RemoteRunUnavailable()
                raise RunClientError("Atlas authentication expired. Run 'seeknal auth login'.")
            if response.status_code == 403:
                if is_runtime_path:
                    self._remote_api_confirmed = True
                if allow_check_denial:
                    return response
                raise RunClientError("You do not have access to this run.")
            if is_runtime_path and response.status_code in (405, 501):
                raise RemoteRunUnavailable()
            if response.status_code == 404:
                if is_runtime_path and not (
                    self._remote_api_confirmed and path.startswith("/api/runtime/v1/runs/")
                ):
                    raise RemoteRunUnavailable(not_found_message or REMOTE_RUN_UNAVAILABLE_MESSAGE)
                raise RunClientError("Run not found.")
            if not 200 <= response.status_code < 300:
                if cancellation and (response.status_code >= 500 or response.status_code in (408, 429) or 300 <= response.status_code < 400):
                    raise RunClientError("Atlas is unavailable; cancellation outcome is unknown. Check status before retrying.")
                if response.status_code >= 500:
                    raise RunClientError("Atlas is unavailable. Try again later.")
                raise RunClientError("Atlas could not process the run request.")
            if is_runtime_path:
                self._remote_api_confirmed = True
            return response

    def _request(self, method: str, run_id: str, reason: str | None = None) -> dict[str, Any]:
        validate_run_id(run_id)
        if method == "POST":
            validate_cancel_reason(reason if isinstance(reason, str) else "")
        path = f"/api/runtime/v1/runs/{run_id}"
        if method == "POST":
            path += "/cancel"
        response = self._send(
            method, path,
            payload={"reason": reason} if method == "POST" else None,
            cancellation=method == "POST",
        )
        try:
            result = response.json()
        except (ValueError, UnicodeError):
            if method == "POST":
                raise RunClientError("Atlas returned an invalid cancellation response; outcome is unknown. Check status before retrying.") from None
            raise RunClientError("Atlas returned an invalid run response.") from None
        if (
            not isinstance(result, dict)
            or result.get("run_id") != run_id
            or not isinstance(result.get("status"), str)
            or result["status"] not in _STATUSES
            or (method == "POST" and not isinstance(result.get("changed"), bool))
        ):
            if method == "POST":
                raise RunClientError("Atlas returned an invalid cancellation response; outcome is unknown. Check status before retrying.")
            raise RunClientError("Atlas returned an invalid run response.")
        safe = {"run_id": run_id, "status": result["status"]}
        if method == "POST":
            safe["changed"] = result["changed"]
        return safe

    def get_status(self, run_id: str) -> dict[str, Any]:
        return self._request("GET", run_id)

    def cancel(self, run_id: str, reason: str) -> dict[str, Any]:
        return self._request("POST", run_id, reason)

    def event_secrets(self) -> tuple[str, ...]:
        """Return bearer values that event payloads must never contain."""
        return tuple(sorted(self._known_tokens))

    @contextmanager
    def open_event_stream(self, run_id: str, since: int):
        """Open one authenticated SSE request, closing every response on exit."""
        validate_run_id(run_id)
        if (
            not isinstance(since, int)
            or isinstance(since, bool)
            or not 0 <= since <= 9_007_199_254_740_991
        ):
            raise RunClientError("Run event cursor must be a nonnegative safe integer.")
        if not self._token or not self._token.strip():
            raise RunClientError("Atlas authentication is required. Run 'seeknal auth login'.")
        path = f"/api/runtime/v1/runs/{run_id}/events"
        refreshed = False
        timeout = httpx.Timeout(
            self._config.timeout_seconds,
            read=max(30.0, self._config.timeout_seconds),
        )
        while True:
            should_retry = False
            try:
                with ExitStack() as stack:
                    if self._client is None:
                        http = stack.enter_context(httpx.Client(
                            timeout=timeout,
                            follow_redirects=False,
                            trust_env=urlsplit(self._base_url).scheme != "http",
                        ))
                    else:
                        http = self._client
                    response = stack.enter_context(http.stream(
                        "GET",
                        f"{self._base_url}{path}",
                        params={"since": str(since)},
                        headers={
                            "Accept": "text/event-stream",
                            "Accept-Encoding": "identity",
                            "Authorization": f"Bearer {self._token}",
                        },
                        timeout=timeout,
                        follow_redirects=False,
                    ))
                    if response.status_code == 401:
                        if self._allow_refresh and not refreshed:
                            refreshed = True
                            try:
                                new_token = self._token_refresher()
                            except Exception:
                                new_token = None
                            if isinstance(new_token, str) and new_token.strip():
                                self._token = new_token
                                self._known_tokens.add(new_token)
                                should_retry = True
                        if not should_retry:
                            if _is_proxy_auth_backstop(response, streamed=True):
                                raise RemoteRunUnavailable()
                            raise RunClientError(
                                "Atlas authentication expired. Run 'seeknal auth login'."
                            )
                    elif response.status_code == 403:
                        self._remote_api_confirmed = True
                        raise RunClientError("You do not have access to this run.")
                    elif response.status_code in (405, 501):
                        raise RemoteRunUnavailable()
                    elif response.status_code == 404:
                        if not self._remote_api_confirmed:
                            raise RemoteRunUnavailable()
                        raise RunClientError("Run not found.")
                    elif response.status_code != 200:
                        raise RunClientError("Atlas could not open the run event stream.")
                    else:
                        self._remote_api_confirmed = True
                        yield response
                        return
            except httpx.TransportError:
                raise
            if not should_retry:
                return

    def iter_events(
        self,
        run_id: str,
        *,
        since: int = 0,
        follow: bool = True,
        max_resumes: int = 4,
    ):
        """Iterate strict stored events, resuming recoverable reads when following."""
        validate_run_id(run_id)
        if (
            not isinstance(since, int)
            or isinstance(since, bool)
            or not 0 <= since <= 9_007_199_254_740_991
        ):
            raise RunClientError("Run event cursor must be a nonnegative safe integer.")
        from seeknal.integrations.atlas_run_events import iter_run_events

        return iter_run_events(
            self,
            run_id,
            since=since,
            follow=follow,
            max_resumes=max_resumes,
        )

    def get_env_descriptor(self, project: str, env: str) -> dict[str, Any]:
        """Fetch the public compile-environment projection."""
        if not isinstance(project, str) or not PROJECT_PATTERN.fullmatch(project):
            raise RunClientError("Invalid remote project or environment.")
        if not isinstance(env, str) or not ENV_PATTERN.fullmatch(env):
            raise RunClientError("Invalid remote project or environment.")
        not_found_message = (
            f"Atlas found no project '{project}' with environment '{env}'; "
            "check --env and the project name; if they are right, "
            "this Atlas may not offer remote runs yet."
        )
        response = self._send(
            "GET",
            f"/api/runtime/v1/projects/{project}/envs/{env}",
            not_found_message=not_found_message,
        )
        try:
            if response.status_code != 200:
                raise ValueError
            descriptor = response.json()
            from seeknal.remote.options import validate_public_env_descriptor

            validate_public_env_descriptor(descriptor)
            if descriptor["project"] != project or descriptor["env"] != env:
                raise ValueError
        except (CompileError, ValueError, TypeError, KeyError):
            raise RunClientError("Atlas returned an invalid environment descriptor.") from None
        return descriptor

    def upload_bundle(self, archive: bytes, manifest: dict[str, Any]) -> dict[str, Any]:
        """Stage one bounded bundle and validate the exact ingest acknowledgment."""
        try:
            validate_manifest(manifest)
            digest = bundle_sha256(manifest)
            project = manifest["project"]
            files = len(manifest["files"])
            if not isinstance(archive, bytes) or not 0 < len(archive) <= 20 * 1024 * 1024:
                raise ValueError
        except (ValueError, TypeError, KeyError):
            raise RunClientError("Invalid local bundle.") from None
        upload_timeout = max(self._config.timeout_seconds, 120.0)
        response = self._send(
            "POST", "/api/runtime/v1/bundles", content=archive, bundle_digest=digest,
            timeout_seconds=upload_timeout,
        )
        try:
            result = response.json()
        except (ValueError, UnicodeError):
            raise RunClientError("Atlas returned an invalid bundle acknowledgment.") from None
        if (
            response.status_code not in (200, 201)
            or not isinstance(result, dict)
            or set(result) != {"bundle_sha256", "project", "files", "size"}
            or result["bundle_sha256"] != digest or result["project"] != project
            or type(result["files"]) is not int or result["files"] != files
            or type(result["size"]) is not int or result["size"] <= 0
        ):
            raise RunClientError("Atlas returned an invalid bundle acknowledgment.")
        return {"bundle_sha256": digest, "project": project, "files": files, "size": result["size"]}

    @staticmethod
    def _validated_request(request: RunCheckRequest) -> tuple[dict[str, Any], str, str, str]:
        if not isinstance(request, RunCheckRequest):
            raise RunClientError("Invalid run check request.")
        try:
            body = request.body()
            plan = body["plan"]
            options = body["run_options"]
            validate_plan(plan)
            validate_run_options(options)
            plan_digest = plan_sha256(plan)
            options_digest = run_options_sha256(options)
            bundle_digest = body["bundle_sha256"]
            check_release_binding(body["release"], bundle_digest, options)
            if (
                body["plan_sha256"] != plan_digest
                or request.plan_sha256 != plan_digest
                or request.run_options_sha256 != options_digest
                or request.bundle_sha256 != bundle_digest
            ):
                raise ValueError
        except (ValueError, TypeError, KeyError):
            raise RunClientError("Invalid run check request.") from None
        return body, plan_digest, options_digest, bundle_digest

    def check(self, request: RunCheckRequest) -> dict[str, Any]:
        """Check the compiled request; never submit or upload a bundle."""
        body, plan_digest, options_digest, bundle_digest = self._validated_request(request)

        response = self._send("POST", "/api/runtime/v1/runs:check", payload=body, allow_check_denial=True)
        try:
            result = response.json()
        except (ValueError, UnicodeError):
            raise RunClientError("Atlas returned an invalid run check response.") from None
        if response.status_code == 403:
            if isinstance(result, dict) and result.get("error") == "run_not_authorized":
                denials = _check_denials(result.get("denied"))
                if denials:
                    raise RunCheckDenied(denials)
            raise RunClientError("Atlas denied the run check.")
        if (
            response.status_code != 200
            or not isinstance(result, dict)
            or result.get("plan_sha256") != plan_digest
            or result.get("bundle_sha256") != bundle_digest
            or result.get("run_options_sha256") != options_digest
            or not isinstance(result.get("denied"), list)
            or result["denied"] != []
        ):
            raise RunClientError("Atlas returned an invalid or denied run check response.")
        return {
            "plan_sha256": plan_digest, "bundle_sha256": bundle_digest,
            "run_options_sha256": options_digest, "denied": [],
        }

    def submit(self, request: RunCheckRequest) -> dict[str, str]:
        """Submit once; ambiguous outcomes must be reconciled before any retry."""
        body, plan_digest, _options_digest, bundle_digest = self._validated_request(request)
        response = self._send(
            "POST", "/api/runtime/v1/runs:submit", payload=body, submission=True,
        )
        try:
            result = response.json()
        except (ValueError, UnicodeError):
            raise RunSubmitOutcomeUnknown() from None
        if response.status_code == 403:
            if isinstance(result, dict) and result.get("error") == "run_not_authorized":
                denials = _check_denials(result.get("denied"))
                if denials:
                    raise RunCheckDenied(denials)
            raise RunClientError("Atlas denied the run submission.")
        if (
            not isinstance(result, dict)
            or set(result) != {"run_id", "grant_jti", "plan_sha256", "bundle_sha256", "events_url"}
            or not isinstance(result.get("run_id"), str)
            or not ULID_PATTERN.fullmatch(result["run_id"])
            or not isinstance(result.get("grant_jti"), str)
            or not _GRANT_JTI.fullmatch(result["grant_jti"])
            or result.get("plan_sha256") != plan_digest
            or result.get("bundle_sha256") != bundle_digest
            or result.get("events_url") != f"/api/runtime/v1/runs/{result['run_id']}/events"
        ):
            raise RunSubmitOutcomeUnknown()
        return {
            "run_id": result["run_id"], "plan_sha256": plan_digest,
            "bundle_sha256": bundle_digest,
        }


def create_runs_client_from_env() -> AtlasRunsClient | None:
    """Use the existing portal URL and per-user Atlas token configuration."""
    config = atlas_config()
    base_url = os.getenv("ATLAS_PORTAL_URL", "") or config.portal_url
    if not base_url:
        return None
    base_url = _portal_origin(base_url)
    try:
        timeout = float(os.getenv("ATLAS_API_TIMEOUT_SECONDS", "10"))
        if not 0 < timeout < float("inf"):
            raise ValueError
    except ValueError:
        raise RunClientError("Atlas configuration is invalid.") from None
    explicit_token = os.getenv("ATLAS_API_TOKEN")
    token = explicit_token if explicit_token is not None else user_token_from_credentials()
    return AtlasRunsClient(AtlasContractConfig(
        base_url=base_url.rstrip("/"), token=token, timeout_seconds=timeout,
    ), allow_refresh=explicit_token is None)
