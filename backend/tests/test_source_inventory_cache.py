from app.source_inventory_cache import (
    claim_source_inventory_refresh,
    finish_source_inventory_refresh,
    get_source_inventory_summary,
    get_source_inventory_refresh_state,
    invalidate_source_inventory_summary,
    source_inventory_generation,
    set_source_inventory_summary,
)


class FakeRedis:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}
        self.expirations: dict[str, int] = {}

    def get(self, key: str) -> str | None:
        return self.values.get(key)

    def set(
        self,
        key: str,
        value: str,
        ex: int | None = None,
        nx: bool = False,
    ) -> bool:
        if nx and key in self.values:
            return False
        self.values[key] = value
        if ex is not None:
            self.expirations[key] = ex
        return True

    def delete(self, key: str) -> int:
        existed = key in self.values
        self.values.pop(key, None)
        self.expirations.pop(key, None)
        return int(existed)

    def incr(self, key: str) -> int:
        value = int(self.values.get(key, "0")) + 1
        self.values[key] = str(value)
        return value


def test_source_inventory_summary_cache_hits_and_invalidates() -> None:
    redis = FakeRedis()
    summary = {
        "source_counts": {"processing_incomplete": 2},
        "folder_counts": {"album": {"processing_incomplete": 2}},
        "folders": {"album": "album"},
    }

    set_source_inventory_summary(redis, "source-1", summary)

    assert get_source_inventory_summary(redis, "source-1") == {
        "source_id": "source-1",
        **summary,
    }
    assert get_source_inventory_summary(redis, "source-2") is None
    assert redis.expirations

    invalidate_source_inventory_summary(redis)

    assert get_source_inventory_summary(redis, "source-1") is None

    set_source_inventory_summary(redis, "source-1", summary, generation="0")
    assert get_source_inventory_summary(redis, "source-1") is None


def test_source_inventory_refresh_is_deduplicated_and_reports_errors() -> None:
    redis = FakeRedis()
    generation = source_inventory_generation(redis)

    token, pending = claim_source_inventory_refresh(redis, "source-1", generation)
    duplicate_token, duplicate_pending = claim_source_inventory_refresh(
        redis, "source-1", generation
    )

    assert token is not None
    assert pending is True
    assert duplicate_token is None
    assert duplicate_pending is True
    assert get_source_inventory_refresh_state(redis, "source-1", generation) == (
        True,
        None,
    )

    finish_source_inventory_refresh(
        redis, "source-1", generation, token, "summary build failed"
    )

    assert get_source_inventory_refresh_state(redis, "source-1", generation) == (
        False,
        "summary build failed",
    )
    retry_token, retry_pending = claim_source_inventory_refresh(
        redis, "source-1", generation
    )
    assert retry_token is None
    assert retry_pending is False
