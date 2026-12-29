import re
from functools import lru_cache
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit, urlunsplit

from pydantic import BaseModel, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class SyncPeerConfig(BaseModel):
    id: str
    name: str
    origin: str
    token: SecretStr

    @field_validator("id")
    @classmethod
    def validate_id(cls, value: str) -> str:
        if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", value):
            raise ValueError("Peer ID must be a lowercase slug")
        return value

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("Peer name cannot be empty")
        return value

    @field_validator("origin")
    @classmethod
    def validate_origin(cls, value: str) -> str:
        parsed = urlsplit(value.strip())
        if (
            parsed.scheme != "https"
            or not parsed.netloc
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
            or parsed.path not in {"", "/"}
        ):
            raise ValueError("Peer origin must be an HTTPS web-gateway origin")
        return urlunsplit((parsed.scheme, parsed.netloc, "", "", "")).rstrip("/")

    @field_validator("token")
    @classmethod
    def validate_token(cls, value: SecretStr) -> SecretStr:
        if len(value.get_secret_value()) < 32:
            raise ValueError("Peer tokens must be at least 32 characters")
        return value


class Settings(BaseSettings):
    database_url: str = "sqlite:///./photo-master.db"
    redis_url: str = "redis://localhost:6379/0"
    control_redis_url: str = "redis://localhost:6379/1"
    photo_root: Path = Path("./data/photos")
    photo_library_symlink_root: str = ""
    photo_library_symlink_root_2: str = ""
    inbox_root: Path = Path("./data/inbox")
    trash_root: Path = Path("./data/trash")
    preview_root: Path = Path("./data/cache/previews")
    sync_peers: list[SyncPeerConfig] = Field(default_factory=list)
    sync_control_token: SecretStr | None = None
    api_role: Literal["standard", "sync"] = "standard"

    @field_validator("sync_control_token", mode="before")
    @classmethod
    def empty_control_token_is_unconfigured(cls, value: object) -> object:
        return None if value == "" else value

    @model_validator(mode="after")
    def validate_sync_credentials(self) -> "Settings":
        ids = [peer.id for peer in self.sync_peers]
        origins = [peer.origin for peer in self.sync_peers]
        tokens = [peer.token.get_secret_value() for peer in self.sync_peers]
        if len(ids) != len(set(ids)):
            raise ValueError("Configured sync peer IDs must be unique")
        if len(origins) != len(set(origins)):
            raise ValueError("Configured sync peer origins must be unique")
        if len(tokens) != len(set(tokens)):
            raise ValueError("Each configured peer must use a distinct token")
        if self.sync_control_token is not None:
            control_token = self.sync_control_token.get_secret_value()
            if len(control_token) < 32:
                raise ValueError("SYNC_CONTROL_TOKEN must be at least 32 characters")
            if control_token in tokens:
                raise ValueError("SYNC_CONTROL_TOKEN must differ from peer tokens")
        return self

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


@lru_cache
def get_settings() -> Settings:
    return Settings()
