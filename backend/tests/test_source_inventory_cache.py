from app.source_inventory_cache import (
    get_source_inventory_summary,
    invalidate_source_inventory_summary,
    set_source_inventory_summary,
)


class FakeRedis:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}
        self.expirations: dict[str, int] = {}

    def get(self, key: str) -> str | None:
        return self.values.get(key)

    def set(self, key: str, value: str, ex: int | None = None) -> bool:
        self.values[key] = value
        if ex is not None:
            self.expirations[key] = ex
        return True

    def delete(self, key: str) -> int:
        existed = key in self.values
        self.values.pop(key, None)
        self.expirations.pop(key, None)
        return int(existed)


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
