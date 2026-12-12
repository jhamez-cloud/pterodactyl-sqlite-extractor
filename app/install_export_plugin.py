from __future__ import annotations

import argparse
import sys
import time

import paramiko

from app import ptero
from app.config import settings
from app.remote_export import ensure_export_plugin, export_plugin_status
from app.sftp_sync import _open_sftp


def _wait_until_ready(timeout_seconds: int, poll_seconds: float = 2.0) -> dict | None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        client: paramiko.SSHClient | None = None
        try:
            client, sftp = _open_sftp()
            status = export_plugin_status(sftp)
            if status is not None:
                return status
        finally:
            if client is not None:
                client.close()
        time.sleep(poll_seconds)
    return None


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Install the server-side incremental WhatsApp export plugin."
    )
    parser.add_argument(
        "--restart",
        action="store_true",
        help="Restart the Pterodactyl server if the plugin does not load automatically.",
    )
    parser.add_argument(
        "--wait-seconds",
        type=int,
        default=60,
        help="How long to wait for the plugin heartbeat (default: 60).",
    )
    args = parser.parse_args()

    client: paramiko.SSHClient | None = None
    try:
        client, sftp = _open_sftp()
        uploaded = ensure_export_plugin(sftp)
        print("Plugin uploaded." if uploaded else "Plugin is already current.")
    finally:
        if client is not None:
            client.close()

    status = _wait_until_ready(min(args.wait_seconds, 10))
    if status is not None:
        print(f"Export worker is ready (PID {status.get('pid', 'unknown')}).")
        return 0

    if not args.restart:
        print(
            "The plugin is installed but the bot has not loaded it yet. "
            "Restart the bot, or re-run with --restart.",
            file=sys.stderr,
        )
        return 1

    if not ptero.is_configured():
        print(
            "Cannot restart automatically: set PTERO_PANEL_URL, PTERO_CLIENT_KEY, "
            "and PTERO_SERVER_IDENTIFIER.",
            file=sys.stderr,
        )
        return 1

    print("Restarting server through the Pterodactyl Client API...")
    ptero.restart_server()
    status = _wait_until_ready(args.wait_seconds)
    if status is None:
        print("The server restarted, but the export worker did not report ready.", file=sys.stderr)
        return 1

    print(f"Export worker is ready (PID {status.get('pid', 'unknown')}).")
    print(f"Requests will be written to {settings.export_temp_dir}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
