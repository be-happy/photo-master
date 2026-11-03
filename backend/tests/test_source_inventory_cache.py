from app.source_inventory_cache import (
    claim_source_inventory_refresh,
    clear_source_inventory_stale_folders,
    finish_source_inventory_refresh,
    get_source_inventory_summary,
    get_source_inventory_refresh_state,
    get_source_inventory_stale_folders,
    mark_source_inventory_stale,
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


def test_source_inventory_summary_is_retained_and_marked_stale() -> None:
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
    assert not redis.expirations

    mark_source_inventory_stale(redis, ["album/nested/photo.jpg"])

    assert get_source_inventory_summary(redis, "source-1")["folders"] == {
        "album": "album"
    }
    assert get_source_inventory_stale_folders(redis) == {"album", "/__library__"}

    clear_source_inventory_stale_folders(redis, "album")
    assert get_source_inventory_stale_folders(redis) == {"/__library__"}
    clear_source_inventory_stale_folders(redis)
    assert get_source_inventory_stale_folders(redis) == set()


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
    assert retry_token is not None
    assert retry_pending is True
