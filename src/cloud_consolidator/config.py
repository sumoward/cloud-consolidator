from __future__ import annotations

import contextlib
import json
import os
import time
from pathlib import Path
from typing import Any

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="CLOUD_CONSOLIDATOR_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    onedrive_client_id: str = ""
    onedrive_tenant_id: str = "consumers"

    gdrive_client_id: str = ""
    gdrive_client_secret: str = ""

    dropbox_client_id: str = ""
    dropbox_client_secret: str = ""

    small_file_concurrency: int = Field(default=8, ge=1, le=32)
    large_file_concurrency: int = Field(default=3, ge=1, le=16)
    large_file_threshold_bytes: int = Field(default=10 * 1024 * 1024, ge=1024)
    chunk_size_bytes: int = Field(default=8 * 1024 * 1024, ge=256 * 1024)

    host: str = "127.0.0.1"
    port: int = 8765
    data_dir: str = ""

    @property
    def resolved_data_dir(self) -> Path:
        if self.data_dir:
            path = Path(self.data_dir).expanduser()
        else:
            xdg = os.environ.get("XDG_CONFIG_HOME")
            base = Path(xdg) if xdg else Path.home() / ".config"
            path = base / "cloud-consolidator"
        path.mkdir(parents=True, exist_ok=True)
        return path

    @property
    def db_path(self) -> Path:
        return self.resolved_data_dir / "state.db"

    @property
    def tokens_path(self) -> Path:
        return self.resolved_data_dir / "tokens.json"

    @property
    def redirect_base_url(self) -> str:
        return f"http://{self.host}:{self.port}"


class TokenStore:
    """Stores OAuth tokens locally with user-only file permissions."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _read_all(self) -> dict[str, dict[str, Any]]:
        if not self.path.exists():
            return {}
        try:
            return json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return {}

    def _write_all(self, data: dict[str, dict[str, Any]]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(data, indent=2), encoding="utf-8")
        with contextlib.suppress(OSError):
            os.chmod(self.path, 0o600)

    def get(self, provider_id: str) -> dict[str, Any] | None:
        return self._read_all().get(provider_id)

    def save(self, provider_id: str, token: dict[str, Any]) -> None:
        all_tokens = self._read_all()
        if "expires_in" in token and "expires_at" not in token:
            token = {**token, "expires_at": time.time() + float(token["expires_in"])}
        all_tokens[provider_id] = token
        self._write_all(all_tokens)

    def delete(self, provider_id: str) -> None:
        all_tokens = self._read_all()
        if provider_id in all_tokens:
            del all_tokens[provider_id]
            self._write_all(all_tokens)

    def is_expired(self, provider_id: str, margin_seconds: int = 120) -> bool:
        token = self.get(provider_id)
        if not token:
            return True
        expires_at = token.get("expires_at")
        if expires_at is None:
            return False
        return time.time() + margin_seconds >= float(expires_at)
