"""Client-side input, credential, path, and wire-response validation helpers."""

from __future__ import annotations

import email.utils
import json
import math
import os
import posixpath
import re
import time
import urllib.parse
from typing import Any, Mapping

from ._version import MIN_API_VERSION
from .errors import InvalidRequestError, ResponseError
from .models import (
    AsyncJob,
    AsyncSubmission,
    BatchResult,
    CallerCapabilities,
    CallerLimits,
    CallerQuota,
    CatalogCoverage,
    CatalogPackage,
    ExecutionResult,
    HealthStatus,
    InstallHint,
    InstallHintRequest,
    InstallResult,
    InstalledPackage,
    LanguageInfo,
    LanguageList,
    NetworkPolicy,
    PackageCatalog,
    QuotaInfo,
    RateLimitInfo,
    ResponseMeta,
    SessionFileInfo,
    SessionFileList,
    SessionFileUpload,
    SessionInfo,
    SessionList,
    SessionResult,
    SkippedPackage,
    StreamResult,
)

DEFAULT_DIRECT_BASE_URL = "https://api.sandboxapi.dev"
DEFAULT_RAPIDAPI_BASE_URL = "https://sandboxapi.p.rapidapi.com"
RAPIDAPI_HOST_HEADER = "sandboxapi.p.rapidapi.com"

MAX_REQUEST_BODY_BYTES = 2 * 1024 * 1024
MAX_JSON_RESPONSE_BYTES = 13 * 1024 * 1024
MAX_BATCH_RESPONSE_BYTES = 40 * 1024 * 1024
MAX_ERROR_RESPONSE_BYTES = 64 * 1024
MAX_SESSION_FILE_BYTES = 5 * 1024 * 1024
MAX_SESSION_FILE_PATH_BYTES = 256
MAX_SESSION_FILE_SEGMENT_BYTES = 128
MAX_SESSION_FILE_DEPTH = 5

RESERVED_SESSION_TOP_DIRS = frozenset(
    {".exec", ".local", ".npm-global", ".cache", "node_modules"}
)
PYTHON_PERSISTENT_ALIASES = frozenset({"python3", "python", "py", "py3"})

_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
_API_KEY_RE = re.compile(r"^[!-~]{1,4096}$")
_IDEMPOTENCY_KEY_RE = re.compile(r"^[!-~]{1,128}$")
_ERROR_CODE_RE = re.compile(r"^[A-Z0-9_]{1,80}$")
_INT_SECONDS_RE = re.compile(r"^\d{1,10}$")


def is_direct_key(key: str) -> bool:
    return isinstance(key, str) and key.startswith("sbx_")


def validate_identifier(value: str, label: str = "identifier") -> str:
    if not isinstance(value, str) or not _IDENTIFIER_RE.fullmatch(value):
        raise InvalidRequestError(f"Expected a bounded {label}")
    return value


def known_identifier(value: Any) -> str | None:
    return value if isinstance(value, str) and _IDENTIFIER_RE.fullmatch(value) else None


def validate_positive_budget(value: float, maximum: float = 3600.0) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or not 0 < value <= maximum
    ):
        raise InvalidRequestError("Use a finite positive client budget")
    return float(value)


def resolve_auth_and_key(
    api_key: str | None = None,
    *,
    auth: str | None = None,
    direct_key: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> tuple[str, str]:
    """Resolve explicit or environment credentials without cross-channel fallback.

    In the environment, SANDBOXAPI_DIRECT_KEY and SANDBOXAPI_KEY hold a Direct key and
    SANDBOXAPI_RAPIDAPI_KEY a RapidAPI key. SANDBOXAPI_API_KEY is a Direct key if it starts
    with `sbx_`, and a RapidAPI key otherwise. A Direct key wins unless `auth` says otherwise.
    Different keys for the channel that is used are an error; other keys are ignored.
    """
    env = os.environ if environ is None else environ
    if auth is not None and auth not in ("direct", "rapidapi"):
        raise InvalidRequestError("Choose auth='direct' or auth='rapidapi'")
    if api_key is not None and direct_key is not None:
        raise InvalidRequestError("Provide only one of api_key or direct_key")
    if auth == "rapidapi" and direct_key is not None:
        raise InvalidRequestError("direct_key cannot be used with auth='rapidapi'")

    chosen_auth = auth
    chosen_key: str | None = None

    if direct_key is not None:
        chosen_auth = "direct"
        chosen_key = direct_key
    elif api_key is not None:
        if chosen_auth is None:
            chosen_auth = "direct" if is_direct_key(api_key) else "rapidapi"
        chosen_key = api_key
    else:
        # An empty variable counts as unset.
        env_direct = env.get("SANDBOXAPI_DIRECT_KEY") or None
        env_key = env.get("SANDBOXAPI_KEY") or None
        env_api = env.get("SANDBOXAPI_API_KEY") or None  # Its prefix shows the channel.
        env_rapid = env.get("SANDBOXAPI_RAPIDAPI_KEY") or None
        api_as_direct = env_api if env_api is not None and is_direct_key(env_api) else None
        api_as_rapid = env_api if api_as_direct is None else None
        candidates = [k for k in (env_direct, env_key, api_as_direct) if k is not None]
        if chosen_auth is None:
            chosen_auth = "direct" if candidates else "rapidapi"
        if chosen_auth == "rapidapi":
            candidates = [k for k in (env_rapid, api_as_rapid) if k is not None]
        elif not candidates and env_api is not None:
            candidates = [env_api]
        if len(set(candidates)) > 1:
            names = (
                "SANDBOXAPI_DIRECT_KEY, SANDBOXAPI_API_KEY and SANDBOXAPI_KEY"
                if chosen_auth == "direct"
                else "SANDBOXAPI_API_KEY and SANDBOXAPI_RAPIDAPI_KEY"
            )
            raise InvalidRequestError(f"Conflicting {names} environment variables; set only one")
        if not candidates:
            raise InvalidRequestError(
                "No credential found: set api_key/direct_key or SANDBOXAPI_DIRECT_KEY / SANDBOXAPI_API_KEY / "
                "SANDBOXAPI_KEY / SANDBOXAPI_RAPIDAPI_KEY"
            )
        chosen_key = candidates[0]

    if not chosen_key or not isinstance(chosen_key, str) or not _API_KEY_RE.fullmatch(chosen_key):
        raise InvalidRequestError("Set a valid server-side credential without whitespace or control characters")
    if chosen_auth not in ("direct", "rapidapi"):
        raise InvalidRequestError("Choose auth='direct' or auth='rapidapi'")
    if chosen_auth == "rapidapi" and is_direct_key(chosen_key):
        raise InvalidRequestError("Direct API keys (sbx_*) cannot be used with auth='rapidapi'")
    return chosen_auth, chosen_key


def _matches_domain(host: str, domain: str) -> bool:
    return host == domain or host.endswith("." + domain)


def validate_base_url(
    raw_url: str | None,
    auth: str,
    *,
    allow_custom_origin: bool = False,
) -> str:
    base_url = (
        raw_url
        if raw_url is not None
        else (DEFAULT_DIRECT_BASE_URL if auth == "direct" else DEFAULT_RAPIDAPI_BASE_URL)
    )
    if not isinstance(base_url, str) or not base_url:
        raise InvalidRequestError("Base URL must be a non-empty HTTPS or loopback HTTP origin")
    if not base_url.isascii() or any(ord(ch) <= 32 or ord(ch) == 127 for ch in base_url):
        raise InvalidRequestError("Expected an ASCII origin without whitespace or control characters")
    try:
        origin = urllib.parse.urlsplit(base_url)
        port = origin.port
    except ValueError:
        raise InvalidRequestError("Base URL has an invalid host or port") from None
    if "%" in origin.netloc or urllib.parse.unquote(origin.netloc) != origin.netloc:
        raise InvalidRequestError("Base URL authority must not contain percent-encoded characters")
    host = (origin.hostname or "").lower().rstrip(".")
    is_loopback = host in ("localhost", "127.0.0.1", "::1")
    if (
        not host
        or (origin.scheme != "https" and not (origin.scheme == "http" and is_loopback))
        or origin.username
        or origin.password
        or origin.query
        or origin.fragment
        or origin.path not in ("", "/")
    ):
        raise InvalidRequestError("Use an HTTPS origin, or loopback HTTP (localhost/127.0.0.1/::1) for local tests")
    default_port = 443 if origin.scheme == "https" else 80
    formatted_host = f"[{host}]" if ":" in host else host
    canonical = f"{origin.scheme}://{formatted_host}"
    if port is not None and port != default_port:
        canonical = f"{canonical}:{port}"

    if auth == "direct" and _matches_domain(host, "rapidapi.com"):
        raise InvalidRequestError("Direct credentials cannot target a RapidAPI origin")
    if auth == "rapidapi" and _matches_domain(host, "sandboxapi.dev"):
        raise InvalidRequestError("RapidAPI credentials cannot target a Direct SandboxAPI origin")

    official = DEFAULT_DIRECT_BASE_URL if auth == "direct" else DEFAULT_RAPIDAPI_BASE_URL
    if canonical != official and not is_loopback and not allow_custom_origin:
        raise InvalidRequestError("Custom HTTPS origins require allow_custom_origin=True")
    return canonical


def validate_endpoint(endpoint: str) -> str:
    if (
        not isinstance(endpoint, str)
        or not endpoint.startswith("/v1/")
        or "#" in endpoint
        or "\\" in endpoint
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in endpoint)
    ):
        raise InvalidRequestError("Expected a safe /v1/ endpoint path")
    path_part, _, _ = endpoint.partition("?")
    lowered_path = path_part.lower()
    if "%2f" in lowered_path or "%5c" in lowered_path:
        raise InvalidRequestError("Expected a safe /v1/ endpoint path")
    for seg in path_part.split("/")[1:]:
        decoded = urllib.parse.unquote(seg)
        if seg in (".", "..") or decoded in (".", "..") or "/" in decoded or "\\" in decoded:
            raise InvalidRequestError("Expected a safe /v1/ endpoint path")
    return endpoint


def validate_idempotency_key(
    key: str | None,
    auth: str,
    method: str = "POST",
) -> str | None:
    if key is None:
        return None
    if method.upper() != "POST":
        raise InvalidRequestError("Idempotency-Key is only supported on POST requests")
    if auth != "direct" or not isinstance(key, str) or not _IDEMPOTENCY_KEY_RE.fullmatch(key):
        raise InvalidRequestError("Idempotency-Key requires Direct REST auth and 1-128 printable ASCII characters")
    return key


def serialize_network_policy(network: NetworkPolicy | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(network, NetworkPolicy):
        return network.to_payload()
    if not isinstance(network, Mapping):
        raise InvalidRequestError("network must be a NetworkPolicy or mapping")
    enabled = network.get("enabled", False)
    if type(enabled) is not bool:
        raise InvalidRequestError("network.enabled must be a boolean")
    payload: dict[str, Any] = {"enabled": enabled}
    if "allowed_domains" in network and network["allowed_domains"] is not None:
        domains = network["allowed_domains"]
        if isinstance(domains, (str, bytes)) or not hasattr(domains, "__iter__"):
            raise InvalidRequestError("network.allowed_domains must be a sequence of strings")
        domain_list = list(domains)
        if not all(isinstance(d, str) for d in domain_list):
            raise InvalidRequestError("network.allowed_domains must contain only strings")
        payload["allowed_domains"] = domain_list
    return payload


def serialize_execution_request(
    code: str,
    *,
    language: str,
    timeout: int | None = None,
    stdin: str | None = None,
    network: NetworkPolicy | Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    if not isinstance(language, str) or not language.strip():
        raise InvalidRequestError("language must be a non-empty string")
    if not isinstance(code, str):
        raise InvalidRequestError("code must be a string")
    body: dict[str, Any] = {"language": language, "code": code}
    if timeout is not None:
        if type(timeout) is not int or timeout < 0:
            raise InvalidRequestError("timeout must be a non-negative integer")
        body["timeout"] = timeout
    if stdin is not None:
        if not isinstance(stdin, str):
            raise InvalidRequestError("stdin must be a string")
        body["stdin"] = stdin
    if network is not None:
        body["network"] = serialize_network_policy(network)
    return body


def serialize_session_execute_request(
    code: str,
    *,
    stdin: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    if not isinstance(code, str):
        raise InvalidRequestError("code must be a string")
    body: dict[str, Any] = {"code": code}
    if stdin is not None:
        if not isinstance(stdin, str):
            raise InvalidRequestError("stdin must be a string")
        body["stdin"] = stdin
    if timeout is not None:
        if type(timeout) is not int or timeout < 0:
            raise InvalidRequestError("timeout must be a non-negative integer")
        body["timeout"] = timeout
    return body


def validate_max_polls(value: int | None) -> int | None:
    if value is not None and (type(value) is not int or not 1 <= value <= 1000):
        raise InvalidRequestError("max_polls must be None or an integer between 1 and 1000")
    return value


def is_compatible_server_version(version: str, min_version: str = MIN_API_VERSION) -> bool:
    """Compare leading major.minor.patch tuples against MIN_API_VERSION."""
    def _parse(raw: str) -> tuple[int, int, int] | None:
        if not isinstance(raw, str):
            return None
        match = re.match(r"^v?(\d+)\.(\d+)\.(\d+)", raw.strip())
        if not match:
            return None
        return int(match.group(1)), int(match.group(2)), int(match.group(3))

    actual = _parse(version)
    minimum = _parse(min_version)
    return actual is not None and minimum is not None and actual >= minimum


def clean_session_file_path(raw: str) -> str:
    """Validate and normalize a /home/sandbox relative file path, with the same rules as the server."""
    if not isinstance(raw, str):
        raise InvalidRequestError("Session file path must be a string")
    trimmed = raw[1:] if raw.startswith("/") else raw
    try:
        encoded = trimmed.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise InvalidRequestError("Invalid UTF-8 in session file path") from exc
    if not trimmed or len(encoded) > MAX_SESSION_FILE_PATH_BYTES:
        raise InvalidRequestError("Invalid session file path")
    for ch in trimmed:
        code = ord(ch)
        if code < 0x20 or code == 0x7F or ch == "\\":
            raise InvalidRequestError("Session file path contains disallowed characters")
    if trimmed.endswith("/"):
        raise InvalidRequestError("Session file path cannot end with '/'")
    segments = trimmed.split("/")
    if len(segments) > MAX_SESSION_FILE_DEPTH:
        raise InvalidRequestError(f"Session file path exceeds {MAX_SESSION_FILE_DEPTH} segments")
    for seg in segments:
        if not seg or seg in (".", "..") or len(seg.encode("utf-8")) > MAX_SESSION_FILE_SEGMENT_BYTES:
            raise InvalidRequestError("Session file path contains an invalid segment")
    if segments[0] in RESERVED_SESSION_TOP_DIRS:
        raise InvalidRequestError(f"Session file path cannot target reserved directory '{segments[0]}'")
    cleaned = posixpath.normpath(trimmed)
    if cleaned in (".", "..") or cleaned.startswith("/") or cleaned.startswith("../"):
        raise InvalidRequestError("Invalid session file path")
    return cleaned


def encode_session_file_path(clean_path: str) -> str:
    return "/".join(urllib.parse.quote(seg, safe="") for seg in clean_path.split("/"))


def validate_interpreter_mode(
    mode: str | None,
    language: str,
    network: NetworkPolicy | dict[str, Any] | None = None,
) -> str | None:
    """Mirror v4.4 fail-closed interpreter_mode validation before dispatch."""
    if mode is None:
        return None
    if mode == "fresh":
        return "fresh"
    if mode != "persistent":
        raise InvalidRequestError('interpreter_mode must be "fresh" or "persistent"')
    if not isinstance(language, str) or language.strip().lower() not in PYTHON_PERSISTENT_ALIASES:
        raise InvalidRequestError('interpreter_mode="persistent" is only supported for python3 sessions')
    net_enabled = False
    if isinstance(network, NetworkPolicy):
        net_enabled = bool(network.enabled)
    elif isinstance(network, dict):
        net_enabled = bool(network.get("enabled"))
    if net_enabled:
        raise InvalidRequestError('interpreter_mode="persistent" cannot be enabled with network.enabled=True')
    return "persistent"


def parse_strict_json(raw: bytes | bytearray, *, phase: str = "response") -> Any:
    """Decode strict UTF-8 JSON rejecting duplicate keys and NaN/Infinity."""

    def unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for k, v in pairs:
            if k in result:
                raise ValueError("Duplicate JSON object key")
            result[k] = v
        return result

    def reject_constant(val: str) -> Any:
        raise ValueError(f"Nonfinite JSON constant: {val}")

    def finite_float(val: str) -> float:
        num = float(val)
        if not math.isfinite(num):
            raise ValueError("Nonfinite JSON float")
        return num

    try:
        text = bytes(raw).decode("utf-8")
        return json.loads(
            text,
            object_pairs_hook=unique_pairs,
            parse_constant=reject_constant,
            parse_float=finite_float,
        )
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise ResponseError("Malformed JSON response; completion unknown", phase=phase, cause=exc) from exc


def parse_retry_after(
    header_value: str | None,
    body_retry_after: str | None = None,
    *,
    now: float | None = None,
) -> tuple[float | None, str | None]:
    """Parse Retry-After seconds or HTTP-date, preferring HTTP header over JSON body."""
    for raw in (header_value, body_retry_after):
        if raw is None:
            continue
        candidate = raw.strip()
        if not candidate:
            continue
        if _INT_SECONDS_RE.fullmatch(candidate):
            return float(int(candidate)), candidate
        try:
            dt = email.utils.parsedate_to_datetime(candidate)
            if dt is not None:
                ts = dt.timestamp()
                ref = time.time() if now is None else now
                return max(0.0, ts - ref), candidate
        except (TypeError, ValueError, OverflowError):
            continue
    return None, (header_value.strip() if isinstance(header_value, str) and header_value.strip() else None)


def _non_negative_int_header(headers: Mapping[str, str], name: str) -> int | None:
    raw = headers.get(name)
    if raw is None:
        return None
    text = raw.strip()
    if not text or not text.isdigit():
        return None
    return int(text)


def sanitize_request_id(raw: Any, max_len: int = 200) -> str | None:
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in text):
        return None
    return text[:max_len]


def sanitize_message(raw: str, max_len: int = 300) -> str:
    """Reduce gateway text to one bounded line without control characters."""
    return " ".join("".join(ch if ch.isprintable() else " " for ch in raw[:max_len]).split())


def parse_response_meta(
    headers: Mapping[str, str],
    *,
    body_retry_after: str | None = None,
) -> ResponseMeta:
    """Parse the request-id, X-Quota-*, X-RateLimit-* and Retry-After headers."""
    ci = {k.lower(): v for k, v in headers.items()}
    quota = QuotaInfo(
        limit=_non_negative_int_header(ci, "x-quota-limit"),
        remaining=_non_negative_int_header(ci, "x-quota-remaining"),
        reset_at=_non_negative_int_header(ci, "x-quota-reset"),
        used=_non_negative_int_header(ci, "x-quota-used"),
    )
    rate_limit = RateLimitInfo(
        limit=_non_negative_int_header(ci, "x-ratelimit-limit"),
        remaining=_non_negative_int_header(ci, "x-ratelimit-remaining"),
        reset_at=_non_negative_int_header(ci, "x-ratelimit-reset"),
    )
    retry_after, retry_after_raw = parse_retry_after(ci.get("retry-after"), body_retry_after)
    return ResponseMeta(
        request_id=sanitize_request_id(ci.get("x-request-id")),
        account_request_id=sanitize_request_id(ci.get("x-account-request-id")),
        retry_after=retry_after,
        retry_after_raw=retry_after_raw,
        quota=quota,
        rate_limit=rate_limit,
    )


def sanitize_error_code(raw: Any) -> str:
    if isinstance(raw, str) and _ERROR_CODE_RE.fullmatch(raw):
        return raw
    return "HTTP_ERROR"


def _is_int(value: Any) -> bool:
    return type(value) is int


def _is_status(value: Any) -> bool:
    """Accept any name: a later server may add statuses, and callers get the raw string."""
    return isinstance(value, str) and value != ""


def _check_output_text(text: Any, label: str, *, phase: str) -> str:
    if not isinstance(text, str):
        raise ResponseError(f"Malformed {label}", phase=phase)
    try:
        text.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ResponseError(f"Malformed UTF-8 in {label}", phase=phase, cause=exc) from exc
    return text


def _parse_install_hint(raw: Any, *, phase: str) -> InstallHint | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ResponseError("Malformed install_hint", phase=phase)
    api_req = raw.get("api_request")
    if not isinstance(api_req, dict) or not isinstance(api_req.get("manager"), str) or not isinstance(api_req.get("packages"), list):
        raise ResponseError("Malformed install_hint.api_request", phase=phase)
    pkgs = tuple(p for p in api_req["packages"] if isinstance(p, str))
    if len(pkgs) != len(api_req["packages"]):
        raise ResponseError("Malformed install_hint.api_request.packages", phase=phase)
    return InstallHint(
        package=str(raw.get("package", "")),
        manager=str(raw.get("manager", "")),
        curl_example=str(raw.get("curl_example", "")),
        api_request=InstallHintRequest(manager=api_req["manager"], packages=pkgs),
        note=str(raw.get("note", "")),
    )


def parse_execution_result(
    value: Any,
    *,
    meta: ResponseMeta | None = None,
    phase: str = "execute",
    require_envelope_fields: bool = True,
    allow_empty_id: bool = False,
) -> ExecutionResult:
    if not isinstance(value, dict):
        raise ResponseError("Malformed execution response", phase=phase)
    status = value.get("status")
    if not _is_status(status):
        raise ResponseError("Malformed execution status", phase=phase)
    if not _is_int(value.get("exit_code")):
        raise ResponseError("Malformed execution exit_code", phase=phase)
    stdout = _check_output_text(value.get("stdout"), "stdout", phase=phase)
    stderr = _check_output_text(value.get("stderr"), "stderr", phase=phase)
    if "truncated" in value and type(value["truncated"]) is not bool:
        raise ResponseError("Malformed execution truncated flag", phase=phase)
    for num_key in ("execution_time_ms", "memory_used_kb", "timeout"):
        if num_key in value and (not _is_int(value[num_key]) or value[num_key] < 0):
            raise ResponseError(f"Malformed execution {num_key}", phase=phase)
    exec_id = value.get("id", "")
    language = value.get("language", "")
    if require_envelope_fields:
        if (
            not isinstance(exec_id, str)
            or not (exec_id or allow_empty_id)
            or not isinstance(language, str)
            or not language
        ):
            raise ResponseError("Malformed execution envelope fields", phase=phase)
    return ExecutionResult(
        id=exec_id if isinstance(exec_id, str) else "",
        status=status,
        language=language if isinstance(language, str) else "",
        stdout=stdout,
        stderr=stderr,
        exit_code=value["exit_code"],
        execution_time_ms=value.get("execution_time_ms", 0),
        memory_used_kb=value.get("memory_used_kb", 0),
        timeout=value.get("timeout", 0),
        created_at=value.get("created_at") if isinstance(value.get("created_at"), str) else None,
        truncated=bool(value.get("truncated", False)),
        install_hint=_parse_install_hint(value.get("install_hint"), phase=phase),
        meta=meta,
    )


def parse_batch_result(
    value: Any,
    expected_count: int,
    *,
    meta: ResponseMeta | None = None,
) -> BatchResult:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("results"), list)
        or not all(_is_int(value.get(k)) and value[k] >= 0 for k in ("total", "completed", "failed"))
        or value["total"] != expected_count
        or value["total"] != len(value["results"])
        or value["completed"] + value["failed"] != value["total"]
    ):
        raise ResponseError("Malformed batch response", phase="batch")
    # The server lists items it has no result for too, without an id.
    results = tuple(
        parse_execution_result(item, meta=meta, phase="batch", allow_empty_id=True)
        for item in value["results"]
    )
    return BatchResult(
        results=results,
        total=value["total"],
        completed=value["completed"],
        failed=value["failed"],
        meta=meta,
    )


def parse_language_list(value: Any, *, meta: ResponseMeta | None = None) -> LanguageList:
    if not isinstance(value, dict) or not isinstance(value.get("languages"), list):
        raise ResponseError("Malformed languages response", phase="languages")
    items: list[LanguageInfo] = []
    for item in value["languages"]:
        if not isinstance(item, dict) or not all(
            isinstance(item.get(k), str) for k in ("id", "name", "version")
        ):
            raise ResponseError("Malformed language entry", phase="languages")
        aliases_raw = item.get("aliases") or []
        if not isinstance(aliases_raw, list) or not all(isinstance(a, str) for a in aliases_raw):
            raise ResponseError("Malformed language aliases", phase="languages")
        items.append(
            LanguageInfo(
                id=item["id"],
                name=item["name"],
                version=item["version"],
                aliases=tuple(aliases_raw),
                file_extension=item.get("file_extension", "") if isinstance(item.get("file_extension"), str) else "",
                example=item.get("example", "") if isinstance(item.get("example"), str) else "",
            )
        )
    return LanguageList(languages=tuple(items), meta=meta)


def parse_health_status(value: Any, *, meta: ResponseMeta | None = None) -> HealthStatus:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("status"), str)
        or not isinstance(value.get("version"), str)
    ):
        raise ResponseError("Malformed health response", phase="health")
    uptime = value.get("uptime_seconds", 0)
    if not _is_int(uptime) or uptime < 0:
        raise ResponseError("Malformed health uptime_seconds", phase="health")
    return HealthStatus(
        status=value["status"],
        version=value["version"],
        docker=str(value.get("docker", "")),
        redis=str(value.get("redis", "")),
        managed_https_egress=str(value.get("managed_https_egress", "")),
        uptime_seconds=uptime,
        meta=meta,
    )


def parse_caller_capabilities(value: Any, *, meta: ResponseMeta | None = None) -> CallerCapabilities:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("channel"), str)
        or not isinstance(value.get("billing_channel"), str)
        or not isinstance(value.get("tier"), str)
        or not isinstance(value.get("languages"), list)
        or not isinstance(value.get("limits"), dict)
        or not isinstance(value.get("quota"), dict)
        or not isinstance(value.get("billing_rules"), dict)
    ):
        raise ResponseError("Malformed /v1/me response", phase="me")
    langs = tuple(l for l in value["languages"] if isinstance(l, str))
    if len(langs) != len(value["languages"]):
        raise ResponseError("Malformed /v1/me languages", phase="me")
    lim = value["limits"]

    def _lim_int(key: str) -> int:
        if key not in lim:
            return 0
        raw_v = lim[key]
        if not _is_int(raw_v) or raw_v < 0:
            raise ResponseError(f"Malformed /v1/me limits.{key}", phase="me")
        return raw_v

    def _lim_bool(key: str) -> bool:
        if key not in lim:
            return False
        raw_v = lim[key]
        if type(raw_v) is not bool:
            raise ResponseError(f"Malformed /v1/me limits.{key}", phase="me")
        return raw_v

    limits = CallerLimits(
        sync_timeout_max_seconds=_lim_int("sync_timeout_max_seconds"),
        async_timeout_max_seconds=_lim_int("async_timeout_max_seconds"),
        max_batch_items=_lim_int("max_batch_items"),
        max_code_size_bytes=_lim_int("max_code_size_bytes"),
        max_stdin_size_bytes=_lim_int("max_stdin_size_bytes"),
        max_request_body_bytes=_lim_int("max_request_body_bytes"),
        max_output_size_bytes=_lim_int("max_output_size_bytes"),
        sessions_enabled=_lim_bool("sessions_enabled"),
        max_concurrent_sessions=_lim_int("max_concurrent_sessions"),
        session_idle_ttl_max_seconds=_lim_int("session_idle_ttl_max_seconds"),
        session_files_enabled=_lim_bool("session_files_enabled"),
        session_max_file_bytes=_lim_int("session_max_file_bytes"),
        session_max_total_file_bytes=_lim_int("session_max_total_file_bytes"),
        package_install_enabled=_lim_bool("package_install_enabled"),
        network_enabled=_lim_bool("network_enabled"),
        network_allowed_domains_enabled=_lim_bool("network_allowed_domains_enabled"),
        network_max_domain_rules=_lim_int("network_max_domain_rules"),
        async_enabled=_lim_bool("async_enabled"),
        raw=dict(lim),
    )
    q = value["quota"]
    if type(q.get("known")) is not bool:
        raise ResponseError("Malformed /v1/me quota.known", phase="me")
    quota = CallerQuota(
        known=q["known"],
        limit=q["limit"] if _is_int(q.get("limit")) else None,
        used=q["used"] if _is_int(q.get("used")) else None,
        remaining=q["remaining"] if _is_int(q.get("remaining")) else None,
        reset_at=q["reset_at"] if isinstance(q.get("reset_at"), str) else None,
    )
    rules = {str(k): str(v) for k, v in value["billing_rules"].items()}
    return CallerCapabilities(
        channel=value["channel"],
        billing_channel=value["billing_channel"],
        tier=value["tier"],
        languages=langs,
        limits=limits,
        quota=quota,
        billing_rules=rules,
        meta=meta,
    )


def parse_package_catalog(value: Any, *, meta: ResponseMeta | None = None) -> PackageCatalog:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("packages"), list)
        or not _is_int(value.get("total"))
        or not _is_int(value.get("returned"))
        or type(value.get("truncated")) is not bool
        or not isinstance(value.get("coverage"), dict)
    ):
        raise ResponseError("Malformed /v1/packages response", phase="packages")
    pkgs: list[CatalogPackage] = []
    for p in value["packages"]:
        if not isinstance(p, dict) or not all(
            isinstance(p.get(k), str) for k in ("name", "language", "manager", "source")
        ):
            raise ResponseError("Malformed package catalog entry", phase="packages")
        pkgs.append(
            CatalogPackage(
                name=p["name"],
                version=p.get("version", "") if isinstance(p.get("version"), str) else "",
                language=p["language"],
                manager=p["manager"],
                source=p["source"],
            )
        )
    cov = value["coverage"]
    if type(cov.get("preinstalled_manifest")) is not bool or type(cov.get("curated_allowlist")) is not bool:
        raise ResponseError("Malformed package catalog coverage", phase="packages")
    return PackageCatalog(
        packages=tuple(pkgs),
        total=value["total"],
        returned=value["returned"],
        truncated=value["truncated"],
        coverage=CatalogCoverage(
            preinstalled_manifest=cov["preinstalled_manifest"],
            curated_allowlist=cov["curated_allowlist"],
            note=cov.get("note", "") if isinstance(cov.get("note"), str) else "",
        ),
        meta=meta,
    )


def _canonical_origin(parts: urllib.parse.SplitResult) -> str:
    host = (parts.hostname or "").lower().rstrip(".")
    formatted = f"[{host}]" if ":" in host else host
    port = parts.port
    default_port = 443 if parts.scheme == "https" else 80
    if port is not None and port != default_port:
        return f"{parts.scheme}://{formatted}:{port}"
    return f"{parts.scheme}://{formatted}"


def parse_async_submission(
    value: Any,
    *,
    meta: ResponseMeta | None = None,
    expected_origin: str | None = None,
) -> AsyncSubmission:
    if not isinstance(value, dict):
        raise ResponseError("Malformed async submission; completion unknown", phase="submit")
    job_id = known_identifier(value.get("job_id"))
    if not job_id:
        raise ResponseError("Malformed async submission identifier; completion unknown", phase="submit")
    if not _is_status(value.get("status")):
        raise ResponseError(
            "Malformed async submission status; completion unknown",
            phase="submit",
            known_job_id=job_id,
        )
    poll_url = value.get("poll_url")
    expected_path = f"/v1/executions/{job_id}"
    if not isinstance(poll_url, str) or not poll_url or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in poll_url):
        raise ResponseError(
            "Malformed async poll_url; completion unknown",
            phase="submit",
            known_job_id=job_id,
        )
    if poll_url != expected_path:
        base_origin = expected_origin or DEFAULT_DIRECT_BASE_URL
        try:
            resolved = urllib.parse.urlsplit(urllib.parse.urljoin(f"{base_origin}/v1/execute", poll_url))
            expected_parts = urllib.parse.urlsplit(base_origin)
            valid = (
                not resolved.username
                and not resolved.password
                and not resolved.query
                and not resolved.fragment
                and resolved.path == expected_path
                and _canonical_origin(resolved) == _canonical_origin(expected_parts)
            )
            # If caller omitted expected_origin, only accept relative poll_url forms (no explicit scheme/netloc).
            if expected_origin is None:
                raw_parts = urllib.parse.urlsplit(poll_url)
                if raw_parts.scheme or raw_parts.netloc:
                    valid = False
        except ValueError:
            valid = False
        if not valid:
            raise ResponseError(
                "Malformed async poll_url; completion unknown",
                phase="submit",
                known_job_id=job_id,
            )
    return AsyncSubmission(job_id=job_id, status=value["status"], poll_url=expected_path, meta=meta)


def parse_async_job(
    value: Any,
    expected_job_id: str,
    *,
    meta: ResponseMeta | None = None,
) -> AsyncJob:
    if (
        not isinstance(value, dict)
        or value.get("job_id") != expected_job_id
        or not _is_status(value.get("status"))
    ):
        raise ResponseError("Malformed async job response", phase="poll", known_job_id=expected_job_id)
    result = None
    if value.get("result") is not None:
        result = parse_execution_result(
            value["result"],
            meta=meta,
            phase="poll",
            require_envelope_fields=False,
        )
    error_code = value.get("error_code") if isinstance(value.get("error_code"), str) else None
    error_msg = value.get("error") if isinstance(value.get("error"), str) else None
    if value["status"] == "succeeded" and result is None:
        raise ResponseError("Successful job lacks result", phase="poll", known_job_id=expected_job_id)
    if value["status"] in ("failed", "timeout") and result is None and not (error_code and error_msg):
        raise ResponseError("Failed job lacks diagnostics", phase="poll", known_job_id=expected_job_id)
    return AsyncJob(
        job_id=expected_job_id,
        status=value["status"],
        language=value.get("language", "") if isinstance(value.get("language"), str) else "",
        result=result,
        error_code=error_code,
        error=error_msg,
        submitted_at=value.get("submitted_at") if isinstance(value.get("submitted_at"), str) else None,
        started_at=value.get("started_at") if isinstance(value.get("started_at"), str) else None,
        finished_at=value.get("finished_at") if isinstance(value.get("finished_at"), str) else None,
        request_id=value.get("request_id") if isinstance(value.get("request_id"), str) else None,
        meta=meta,
    )


def parse_session_info(
    value: Any,
    *,
    meta: ResponseMeta | None = None,
    phase: str = "session",
    require_status: bool = False,
    expected_id: str | None = None,
) -> SessionInfo:
    known_id = known_identifier(value.get("id")) if isinstance(value, dict) else None
    if (
        not isinstance(value, dict)
        or not known_id
        or not all(isinstance(value.get(k), str) for k in ("language", "created_at", "expires_at"))
        or not _is_int(value.get("idle_ttl"))
        or value["idle_ttl"] <= 0
    ):
        raise ResponseError(
            "Malformed session response; completion unknown",
            phase=phase,
            known_session_id=known_id,
        )
    if expected_id is not None and known_id != expected_id:
        raise ResponseError("Mismatched session id in status response", phase=phase)
    status = value.get("status")
    if (require_status or status is not None) and not _is_status(status):
        raise ResponseError("Malformed session status", phase=phase, known_session_id=known_id)
    raw_mode = value.get("interpreter_mode")
    if raw_mode is not None and not _is_status(raw_mode):
        raise ResponseError(
            "Malformed session interpreter_mode",
            phase=phase,
            known_session_id=known_id,
        )
    rem = value.get("remaining_ttl_seconds")
    if rem is not None and (not _is_int(rem) or rem < 0):
        raise ResponseError("Malformed session remaining_ttl_seconds", phase=phase, known_session_id=known_id)
    return SessionInfo(
        id=known_id,
        language=value["language"],
        idle_ttl=value["idle_ttl"],
        created_at=value["created_at"],
        expires_at=value["expires_at"],
        status=status,
        last_used_at=value.get("last_used_at") if isinstance(value.get("last_used_at"), str) else None,
        remaining_ttl_seconds=rem,
        interpreter_mode=raw_mode,
        meta=meta,
    )


def parse_session_list(value: Any, *, meta: ResponseMeta | None = None) -> SessionList:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("sessions"), list)
        or not _is_int(value.get("total"))
        or value["total"] < 0
    ):
        raise ResponseError("Malformed session list response", phase="session_list")
    items = tuple(
        parse_session_info(item, meta=meta, phase="session_list", require_status=True)
        for item in value["sessions"]
    )
    return SessionList(sessions=items, total=value["total"], meta=meta)


def parse_session_result(
    value: Any,
    expected_session_id: str,
    *,
    meta: ResponseMeta | None = None,
) -> SessionResult:
    if not isinstance(value, dict):
        raise ResponseError("Malformed session execution response", phase="session_execute", known_session_id=expected_session_id)
    if value.get("session_id") != expected_session_id:
        raise ResponseError("Mismatched session_id in execution result", phase="session_execute", known_session_id=expected_session_id)
    if "kernel_restarted" in value and type(value["kernel_restarted"]) is not bool:
        raise ResponseError("Malformed kernel_restarted flag", phase="session_execute", known_session_id=expected_session_id)
    base = parse_execution_result(value, meta=meta, phase="session_execute", require_envelope_fields=False)
    expires_at = value.get("expires_at", "")
    if not isinstance(expires_at, str):
        raise ResponseError("Malformed session expires_at", phase="session_execute", known_session_id=expected_session_id)
    return SessionResult(
        session_id=expected_session_id,
        status=base.status,
        stdout=base.stdout,
        stderr=base.stderr,
        exit_code=base.exit_code,
        execution_time_ms=base.execution_time_ms,
        memory_used_kb=base.memory_used_kb,
        timeout=base.timeout,
        expires_at=expires_at,
        truncated=base.truncated,
        install_hint=base.install_hint,
        kernel_restarted=bool(value.get("kernel_restarted", False)),
        meta=meta,
    )


def parse_session_file_list(
    value: Any,
    expected_session_id: str,
    *,
    meta: ResponseMeta | None = None,
) -> SessionFileList:
    if (
        not isinstance(value, dict)
        or value.get("session_id") != expected_session_id
        or not isinstance(value.get("files"), list)
        or not _is_int(value.get("total"))
        or not _is_int(value.get("total_bytes"))
        or type(value.get("truncated")) is not bool
    ):
        raise ResponseError("Malformed session file list response", phase="files_list", known_session_id=expected_session_id)
    files: list[SessionFileInfo] = []
    for item in value["files"]:
        if (
            not isinstance(item, dict)
            or not isinstance(item.get("path"), str)
            or not _is_int(item.get("size_bytes"))
            or item["size_bytes"] < 0
            or not isinstance(item.get("content_type"), str)
        ):
            raise ResponseError("Malformed session file entry", phase="files_list", known_session_id=expected_session_id)
        try:
            safe_path = clean_session_file_path(item["path"])
        except ValueError as exc:
            raise ResponseError(
                "Malformed session file path",
                phase="files_list",
                known_session_id=expected_session_id,
                cause=exc,
            ) from exc
        files.append(
            SessionFileInfo(
                path=safe_path,
                size_bytes=item["size_bytes"],
                content_type=item["content_type"],
                modified_at=item.get("modified_at") if isinstance(item.get("modified_at"), str) else None,
            )
        )
    return SessionFileList(
        session_id=expected_session_id,
        files=tuple(files),
        total=value["total"],
        total_bytes=value["total_bytes"],
        truncated=value["truncated"],
        meta=meta,
    )


def parse_session_file_upload(
    value: Any,
    expected_session_id: str,
    *,
    meta: ResponseMeta | None = None,
) -> SessionFileUpload:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("path"), str)
        or not _is_int(value.get("size_bytes"))
        or value["size_bytes"] < 0
        or not _is_int(value.get("total_bytes"))
        or value["total_bytes"] < 0
        or not isinstance(value.get("content_type"), str)
    ):
        raise ResponseError("Malformed file upload response", phase="file_upload", known_session_id=expected_session_id)
    try:
        safe_path = clean_session_file_path(value["path"])
    except ValueError as exc:
        raise ResponseError(
            "Malformed file upload path",
            phase="file_upload",
            known_session_id=expected_session_id,
            cause=exc,
        ) from exc
    return SessionFileUpload(
        path=safe_path,
        size_bytes=value["size_bytes"],
        total_bytes=value["total_bytes"],
        content_type=value["content_type"],
        modified_at=value.get("modified_at") if isinstance(value.get("modified_at"), str) else None,
        meta=meta,
    )


def parse_install_result(
    value: Any,
    expected_session_id: str,
    expected_manager: str,
    *,
    meta: ResponseMeta | None = None,
) -> InstallResult:
    if (
        not isinstance(value, dict)
        or value.get("session_id") != expected_session_id
        or value.get("manager") != expected_manager
        or not _is_status(value.get("status"))
        or not isinstance(value.get("installed"), list)
        or not isinstance(value.get("skipped"), list)
    ):
        raise ResponseError("Malformed install response", phase="install", known_session_id=expected_session_id)
    installed: list[InstalledPackage] = []
    for p in value["installed"]:
        if not isinstance(p, dict) or not all(isinstance(p.get(k), str) for k in ("name", "version", "source")):
            raise ResponseError("Malformed installed package item", phase="install", known_session_id=expected_session_id)
        installed.append(InstalledPackage(name=p["name"], version=p["version"], source=p["source"]))
    skipped: list[SkippedPackage] = []
    for p in value["skipped"]:
        if not isinstance(p, dict) or not isinstance(p.get("name"), str) or not isinstance(p.get("reason"), str):
            raise ResponseError("Malformed skipped package item", phase="install", known_session_id=expected_session_id)
        skipped.append(
            SkippedPackage(
                name=p["name"],
                reason=p["reason"],
                spec=p.get("spec", "") if isinstance(p.get("spec"), str) else "",
                detail=p.get("detail", "") if isinstance(p.get("detail"), str) else "",
                suggested_name=p.get("suggested_name", "") if isinstance(p.get("suggested_name"), str) else "",
            )
        )
    exec_ms = value.get("execution_time_ms", 0)
    if not _is_int(exec_ms) or exec_ms < 0:
        raise ResponseError("Malformed install execution_time_ms", phase="install", known_session_id=expected_session_id)
    cache_hit = value.get("cache_hit_rate", 0.0)
    if isinstance(cache_hit, bool) or not isinstance(cache_hit, (int, float)) or not math.isfinite(cache_hit):
        raise ResponseError("Malformed install cache_hit_rate", phase="install", known_session_id=expected_session_id)
    return InstallResult(
        session_id=expected_session_id,
        manager=expected_manager,
        status=value["status"],
        installed=tuple(installed),
        skipped=tuple(skipped),
        execution_time_ms=exec_ms,
        cache_hit_rate=float(cache_hit),
        meta=meta,
    )


def parse_stream_result(value: Any) -> StreamResult:
    if (
        not isinstance(value, dict)
        or not _is_status(value.get("status"))
        or not _is_int(value.get("exit_code"))
        or ("truncated" in value and type(value["truncated"]) is not bool)
    ):
        raise ResponseError("Malformed SSE result event", phase="stream")
    exec_ms = value.get("execution_time_ms", 0)
    timeout = value.get("timeout", 0)
    if not _is_int(exec_ms) or exec_ms < 0 or not _is_int(timeout) or timeout < 0:
        raise ResponseError("Malformed SSE result metadata", phase="stream")
    return StreamResult(
        status=value["status"],
        exit_code=value["exit_code"],
        execution_time_ms=exec_ms,
        timeout=timeout,
        truncated=bool(value.get("truncated", False)),
    )
