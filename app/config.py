from __future__ import annotations

from pathlib import Path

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

    raw_db_path: Path = Path("data/raw_bot.db")
    web_db_path: Path = Path("data/web_chats.db")
    sync_interval_seconds: int = Field(default=60, ge=10)
    sync_on_startup: bool = False
    cors_origins: list[str] = ["http://localhost:3000"]

    @field_validator("raw_db_path", "web_db_path", "sftp_known_hosts_path", mode="after")
    @classmethod
    def resolve_project_paths(cls, value: Path | None) -> Path | None:
        if value is None:
            return None
        value = value.expanduser()
        return value if value.is_absolute() else (BASE_DIR / value).resolve()


settings = Settings()
