from __future__ import annotations

import re
from pathlib import Path
from urllib.parse import urlsplit

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

BASE_DIR = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=BASE_DIR / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    sftp_host: str = ""
    sftp_port: int = 2022
    sftp_user: str = ""
    sftp_pass: str = ""
    remote_db_path: str = "/database.db"
    sftp_known_hosts_path: Path | None = None
    sftp_timeout_seconds: int = Field(default=30, ge=1)

    ptero_panel_url: str = ""
    ptero_client_key: str = ""
    ptero_server_identifier: str = ""
    ptero_timeout_seconds: int = Field(default=20, ge=1)

    raw_db_path: Path = Path("data/raw_bot.db")
    web_db_path: Path = Path("data/web_chats.db")
    sync_interval_seconds: int = Field(default=60, ge=10)
    sync_on_startup: bool = False
    cors_origins: list[str] = ["http://localhost:3000"]

    export_enabled: bool = True
    export_plugin_dir: str = "/levanter/plugins"
    export_temp_dir: str = "/levanter/temp"
    export_timeout_seconds: int = Field(default=45, ge=5)
    export_poll_seconds: float = Field(default=0.75, ge=0.1, le=5)
    export_plugin_stale_seconds: int = Field(default=120, ge=10)
    export_fallback_full_snapshot: bool = True
    track_session: str = "1"

    @field_validator("sftp_host", mode="before")
    @classmethod
    def normalize_sftp_host(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        raw = value.strip()
        if not raw:
            return raw

        candidate = raw if "://" in raw else f"//{raw}"
        try:
            return urlsplit(candidate).hostname or raw
        except ValueError:
            return raw

    @field_validator("remote_db_path", mode="before")
    @classmethod
    def normalize_remote_db_path(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        raw = value.strip()
        if not raw:
            return raw

        if "#" in raw:
            raw = raw.rsplit("#", 1)[1].strip()
        if "://" in raw:
            raw = urlsplit(raw).path
        if raw and not raw.startswith("/"):
            raw = f"/{raw}"
        return raw

    @field_validator("ptero_panel_url", mode="before")
    @classmethod
    def normalize_panel_url(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        return value.strip().rstrip("/")

    @field_validator("ptero_client_key", "ptero_server_identifier", mode="before")
    @classmethod
    def strip_ptero_values(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value

    @field_validator("export_plugin_dir", "export_temp_dir", mode="before")
    @classmethod
    def normalize_remote_dir(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        raw = value.strip()
        if not raw:
            return raw
        raw = "/" + raw.lstrip("/")
        return raw.rstrip("/") or "/"

    @field_validator("track_session", mode="before")
    @classmethod
    def normalize_track_session(cls, value: object) -> object:
        if value is None:
            return ""
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return str(int(value))
        if not isinstance(value, str):
            return value
        raw = value.strip()
        if raw and not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", raw):
            raise ValueError("TRACK_SESSION must be a session index or identifier")
        return raw

    @field_validator("raw_db_path", "web_db_path", "sftp_known_hosts_path", mode="after")
    @classmethod
    def resolve_project_paths(cls, value: Path | None) -> Path | None:
        if value is None:
            return None
        value = value.expanduser()
        return value if value.is_absolute() else (BASE_DIR / value).resolve()


settings = Settings()
