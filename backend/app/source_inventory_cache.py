import json
import logging
from pathlib import PurePosixPath
from typing import Any, Iterable
from uuid import uuid4

from redis import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

_CACHE_KEY_PREFIX = "library:source-inventory:summary:v4"
_GENERATION_KEY = "library:source-inventory:generation"
_STALE_KEY = "library:source-inventory:stale-top-levels:v1"
_REFRESH_KEY_PREFIX = "library:source-inventory:refresh"
_REFRESH_TTL_SECONDS = 1800
_MAX_CACHE_BYTES = 4 * 1024 * 1024
LIBRARY_STALE_MARKER = "/__library__"


def source_inventory_generation(redis: Redis) -> str:
    try:
        return str(redis.get(_GENERATION_KEY) or "0")
    except RedisError:
        logger.exception("Could not read the Library Source cache generation")
        return "0"


def _summary_key(generation: str) -> str:
    return f"{_CACHE_KEY_PREFIX}:{generation}"


def _refresh_lock_key(source_id: str, generation: str) -> str:
    return f"{_REFRESH_KEY_PREFIX}:{source_id}:{generation}:lock"


def _refresh_state_key(source_id: str, generation: str) -> str:
    return f"{_REFRESH_KEY_PREFIX}:{source_id}:{generation}:state"


def get_source_inventory_summary(
    redis: Redis, source_id: str | None
) -> dict[str, Any] | None:
    generation = source_inventory_generation(redis)
    try:
        cached = redis.get(_summary_key(generation))
    except RedisError:
        logger.exception("Could not read the Library Source summary cache")
        return None
    if cached is None:
        return None
    try:
        summary = json.loads(cached)
    except (TypeError, ValueError):
        logger.exception("Ignoring invalid Library Source summary cache data")
        try:
            redis.delete(_summary_key(generation))
        except RedisError:
            logger.exception("Could not remove invalid Library Source summary cache")
        return None
    if source_id is not None and summary.get("source_id") != source_id:
        return None
    return summary


def set_source_inventory_summary(
    redis: Redis,
    source_id: str,
    summary: dict[str, Any],
    generation: str | None = None,
) -> bool:
    generation = generation or source_inventory_generation(redis)
    value = json.dumps({"source_id": source_id, **summary}, separators=(",", ":"))
    if len(value.encode("utf-8")) > _MAX_CACHE_BYTES:
        logger.warning(
            "Skipping Library Source summary cache because it exceeds %s bytes",
            _MAX_CACHE_BYTES,
        )
        return False
    try:
        redis.set(_summary_key(generation), value)
        return True
    except RedisError:
        logger.exception("Could not write the Library Source summary cache")
        return False


def claim_source_inventory_refresh(
    redis: Redis, source_id: str, generation: str
) -> tuple[str | None, bool]:
    token = uuid4().hex
    lock_key = _refresh_lock_key(source_id, generation)
    try:
        if redis.get(lock_key) is not None:
            return None, True
        acquired = redis.set(
            lock_key, token, ex=_REFRESH_TTL_SECONDS, nx=True
        )
        if acquired:
            try:
                redis.delete(_refresh_state_key(source_id, generation))
            except RedisError:
                logger.exception("Could not clear previous Library Source refresh status")
            return token, True
        return None, redis.get(lock_key) is not None
    except RedisError:
        logger.exception("Could not coordinate a Library Source summary refresh")
        return None, False


def get_source_inventory_refresh_state(
    redis: Redis, source_id: str, generation: str
) -> tuple[bool, str | None]:
    try:
        pending = redis.get(_refresh_lock_key(source_id, generation)) is not None
        state = redis.get(_refresh_state_key(source_id, generation))
    except RedisError:
        logger.exception("Could not read Library Source summary refresh state")
        return False, "Could not read the refresh status from Redis."
    if state is None:
        return pending, None
    try:
        result = json.loads(state)
    except (TypeError, ValueError):
        logger.exception("Ignoring invalid Library Source refresh state")
        return pending, "The saved refresh status is invalid."
    if not isinstance(result, dict):
        logger.warning("Ignoring invalid Library Source refresh state")
        return pending, "The saved refresh status is invalid."
    error = result.get("error")
    if error is not None and not isinstance(error, str):
        logger.warning("Ignoring invalid Library Source refresh error")
        return pending, "The saved refresh status is invalid."
    return pending, error


def finish_source_inventory_refresh(
    redis: Redis,
    source_id: str,
    generation: str,
    token: str,
    error: str | None = None,
) -> None:
    lock_key = _refresh_lock_key(source_id, generation)
    try:
        if redis.get(lock_key) != token:
            return
        redis.set(
            _refresh_state_key(source_id, generation),
            json.dumps(
                {
                    "error": error,
                }
            ),
            ex=_REFRESH_TTL_SECONDS,
        )
        redis.delete(lock_key)
    except RedisError:
        logger.exception("Could not save Library Source summary refresh status")


def get_source_inventory_stale_folders(redis: Redis) -> set[str]:
    try:
        stale = redis.get(_STALE_KEY)
    except RedisError:
        logger.exception("Could not read stale Library Source folder counts")
        return {"*"}
    if stale is None:
        return set()
    try:
        result = json.loads(stale)
    except (TypeError, ValueError):
        logger.exception("Ignoring invalid stale Library Source folder counts")
        return {"*"}
    if not isinstance(result, list) or not all(
        isinstance(folder, str) for folder in result
    ):
        logger.warning("Ignoring invalid stale Library Source folder counts")
        return {"*"}
    return set(result)


def _top_level_folders(summary: dict[str, Any] | None) -> set[str]:
    if not summary:
        return set()
    folders = summary.get("folders")
    if not isinstance(folders, dict):
        return set()
    return {
        folder.split("/", 1)[0]
        for folder in folders
        if isinstance(folder, str) and folder
    }


def mark_source_inventory_stale(
    redis: Redis, relative_paths: Iterable[str] | None = None
) -> None:
    stale = get_source_inventory_stale_folders(redis)
    stale.add(LIBRARY_STALE_MARKER)
    if relative_paths is None:
        summary = get_source_inventory_summary(redis, None)
        top_levels = _top_level_folders(summary)
        stale.update(top_levels or {"*"})
    else:
        for relative_path in relative_paths:
            path = PurePosixPath(relative_path)
            if (
                path.is_absolute()
                or not path.parts
                or "\\" in relative_path
                or any(part in {"", ".", ".."} for part in path.parts)
            ):
                stale.add("*")
            else:
                stale.add(path.parts[0])
    try:
        redis.set(_STALE_KEY, json.dumps(sorted(stale)))
    except RedisError:
        logger.exception("Could not mark Library Source counts stale")


def clear_source_inventory_stale_folders(
    redis: Redis, top_level_folder: str | None = None
) -> None:
    stale = get_source_inventory_stale_folders(redis)
    if top_level_folder is None:
        stale.clear()
    else:
        if "*" in stale:
            summary = get_source_inventory_summary(redis, None)
            stale = _top_level_folders(summary) | {LIBRARY_STALE_MARKER}
        stale.discard(top_level_folder)
    try:
        if stale:
            redis.set(_STALE_KEY, json.dumps(sorted(stale)))
        else:
            redis.delete(_STALE_KEY)
    except RedisError:
        logger.exception("Could not clear stale Library Source counts")
