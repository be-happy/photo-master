import json
import logging
import time
from typing import Any
from uuid import uuid4

from redis import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

_CACHE_KEY_PREFIX = "library:source-inventory:summary:v3"
_GENERATION_KEY = "library:source-inventory:generation"
_REFRESH_KEY_PREFIX = "library:source-inventory:refresh"
_CACHE_TTL_SECONDS = 120
_REFRESH_TTL_SECONDS = 1800
_REFRESH_RETRY_DELAY_SECONDS = 30
_MAX_CACHE_BYTES = 4 * 1024 * 1024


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


def get_source_inventory_summary(redis: Redis, source_id: str) -> dict[str, Any] | None:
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
        invalidate_source_inventory_summary(redis)
        return None
    if summary.get("source_id") != source_id:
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
        redis.set(_summary_key(generation), value, ex=_CACHE_TTL_SECONDS)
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
        state_value = redis.get(_refresh_state_key(source_id, generation))
        if state_value is not None:
            try:
                state = json.loads(state_value)
            except (TypeError, ValueError):
                logger.exception("Ignoring invalid Library Source refresh state")
                state = {}
            if not isinstance(state, dict):
                logger.warning("Ignoring invalid Library Source refresh state")
                state = {}
            retry_after = state.get("retry_after")
            if (
                state.get("error")
                and isinstance(retry_after, (int, float))
                and retry_after > time.time()
            ):
                return None, False
        acquired = redis.set(
            lock_key, token, ex=_REFRESH_TTL_SECONDS, nx=True
        )
        if acquired:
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
                    "retry_after": (
                        time.time() + _REFRESH_RETRY_DELAY_SECONDS
                        if error
                        else None
                    ),
                }
            ),
            ex=_REFRESH_TTL_SECONDS,
        )
        redis.delete(lock_key)
    except RedisError:
        logger.exception("Could not save Library Source summary refresh status")


def invalidate_source_inventory_summary(redis: Redis) -> None:
    try:
        redis.incr(_GENERATION_KEY)
    except RedisError:
        logger.exception("Could not invalidate the Library Source summary cache")
