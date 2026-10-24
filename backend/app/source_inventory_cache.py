import json
import logging
from typing import Any

from redis import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

_CACHE_KEY = "library:source-inventory:summary:v1"
_CACHE_TTL_SECONDS = 120
_MAX_CACHE_BYTES = 4 * 1024 * 1024


def get_source_inventory_summary(redis: Redis, source_id: str) -> dict[str, Any] | None:
    try:
        cached = redis.get(_CACHE_KEY)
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
    redis: Redis, source_id: str, summary: dict[str, Any]
) -> None:
    value = json.dumps({"source_id": source_id, **summary}, separators=(",", ":"))
    if len(value.encode("utf-8")) > _MAX_CACHE_BYTES:
        logger.warning(
            "Skipping Library Source summary cache because it exceeds %s bytes",
            _MAX_CACHE_BYTES,
        )
        return
    try:
        redis.set(_CACHE_KEY, value, ex=_CACHE_TTL_SECONDS)
    except RedisError:
        logger.exception("Could not write the Library Source summary cache")


def invalidate_source_inventory_summary(redis: Redis) -> None:
    try:
        redis.delete(_CACHE_KEY)
    except RedisError:
        logger.exception("Could not invalidate the Library Source summary cache")
