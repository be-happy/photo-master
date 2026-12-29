from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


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
    sync_token: str = ""
    api_role: Literal["standard", "sync"] = "standard"

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


@lru_cache
def get_settings() -> Settings:
    return Settings()
