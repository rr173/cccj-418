"""HTTP JSON client used by the admin CLI, station agents and scenario runner."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Mapping


class ApiError(RuntimeError):
    def __init__(self, status: int, message: str, body: Any = None):
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.body = body


def _url(base: str, path: str, query: Mapping[str, Any] | None = None) -> str:
    url = base.rstrip("/") + path
    if query:
        items = [(k, str(v)) for k, v in query.items() if v is not None]
        if items:
            url += "?" + urllib.parse.urlencode(items)
    return url


def request_json(
    method: str,
    base_or_url: str,
    path: str | None = None,
    payload: Any = None,
    *,
    timeout: float = 5.0,
    query: Mapping[str, Any] | None = None,
) -> Any:
    if path is None:
        url = base_or_url
    else:
        url = _url(base_or_url, path, query)

    data = None
    headers = {"Accept": "application/json"}
    if payload is not None or method.upper() in ("POST", "PUT", "PATCH"):
        data = json.dumps(payload if payload is not None else {}, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, headers=headers, method=method.upper())
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read()
            if not raw:
                return None
            return json.loads(raw.decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body_text = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(body_text) if body_text else None
            message = body.get("error") if isinstance(body, dict) else body_text
        except json.JSONDecodeError:
            body = body_text
            message = body_text
        raise ApiError(exc.code, str(message or exc.reason), body) from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise ApiError(0, f"connection failed: {exc}") from exc


def get_json(base: str, path: str, *, timeout: float = 5.0, query: Mapping[str, Any] | None = None) -> Any:
    return request_json("GET", base, path, timeout=timeout, query=query)


def post_json(base: str, path: str, payload: Any, *, timeout: float = 5.0) -> Any:
    return request_json("POST", base, path, payload, timeout=timeout)


def wait_for_health(base: str, *, timeout: float = 10.0, interval: float = 0.05) -> None:
    import time

    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            result = get_json(base, "/health", timeout=1.0)
            if isinstance(result, dict) and result.get("ok") is True:
                return
        except ApiError as exc:
            last_error = exc
        time.sleep(interval)
    raise TimeoutError(f"service at {base} did not become healthy: {last_error}")
