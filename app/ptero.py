from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from typing import Any

from app.config import settings


class PterodactylError(RuntimeError):
    pass


def is_configured() -> bool:
    return bool(settings.ptero_panel_url and settings.ptero_client_key)


def _server_identifier() -> str:
    identifier = settings.ptero_server_identifier.strip()
    if not identifier:
        raise PterodactylError(
            "PTERO_SERVER_IDENTIFIER must be set to use the Pterodactyl Client API."
        )
    return identifier


def _request(path: str, method: str = "GET", body: dict[str, Any] | None = None) -> dict:
    if not is_configured():
        raise PterodactylError(
            "Pterodactyl Client API is not configured. Set PTERO_PANEL_URL and PTERO_CLIENT_KEY."
        )

    url = f"{settings.ptero_panel_url}/api/client/{path.lstrip('/')}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    request = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={
            "Authorization": f"Bearer {settings.ptero_client_key}",
            "Accept": "Application/vnd.pterodactyl.v1+json",
            "Content-Type": "application/json",
        },
    )

    try:
        with urllib.request.urlopen(request, timeout=settings.ptero_timeout_seconds) as response:
            raw = response.read()
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        detail = ""
        try:
            payload = json.loads(raw)
            detail = payload.get("errors", [{}])[0].get("detail") or payload.get("message", "")
        except (json.JSONDecodeError, AttributeError, IndexError, TypeError):
            detail = raw.decode("utf-8", errors="replace").strip()
        raise PterodactylError(detail or f"Pterodactyl API returned HTTP {exc.code}") from exc
    except urllib.error.URLError as exc:
        raise PterodactylError(f"Could not reach the Pterodactyl panel: {exc.reason}") from exc
    except TimeoutError as exc:
        raise PterodactylError("Pterodactyl API request timed out.") from exc

    if not raw:
        return {}
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise PterodactylError("The Pterodactyl panel returned invalid JSON.") from exc


def send_power_signal(signal: str) -> dict:
    if signal not in {"start", "stop", "restart", "kill"}:
        raise PterodactylError(f"Unsupported power signal: {signal}")
    return _request(
        f"servers/{_server_identifier()}/power",
        method="POST",
        body={"signal": signal},
    )


def restart_server() -> dict:
    return send_power_signal("restart")


def get_resources() -> dict:
    result = _request(f"servers/{_server_identifier()}/resources")
    return result.get("attributes", result)


def wait_for_running(timeout_seconds: int = 90) -> dict:
    deadline = time.monotonic() + timeout_seconds
    last_state = "unknown"

    while time.monotonic() < deadline:
        resources = get_resources()
        last_state = str(resources.get("current_state") or last_state)
        if last_state == "running":
            return resources
        time.sleep(2)

    raise PterodactylError(
        f"Server did not reach the running state within {timeout_seconds}s "
        f"(last state: {last_state})."
    )
