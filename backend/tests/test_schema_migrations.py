from sqlalchemy import create_engine, inspect, text

from app.db import (
    ensure_inbox_location_metadata_columns,
    ensure_video_metadata_columns,
    ensure_video_storyboard_fingerprint_columns,
)


def test_video_metadata_migration_preserves_existing_rows_and_is_idempotent() -> None:
    engine = create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.execute(text("CREATE TABLE photos (id INTEGER PRIMARY KEY)"))
            connection.execute(text("CREATE TABLE inbox_items (id INTEGER PRIMARY KEY)"))
            connection.execute(text("INSERT INTO photos (id) VALUES (7)"))
            connection.execute(text("INSERT INTO inbox_items (id) VALUES (11)"))

        ensure_video_metadata_columns(engine)
        ensure_video_metadata_columns(engine)

        expected_columns = {
            "id",
            "is_video",
            "video_duration_seconds",
            "video_codec",
            "video_frame_count",
        }
        assert {
            column["name"] for column in inspect(engine).get_columns("photos")
        } == expected_columns
        assert {
            column["name"] for column in inspect(engine).get_columns("inbox_items")
        } == expected_columns
        with engine.connect() as connection:
            assert connection.execute(
                text(
                    "SELECT id, is_video, video_duration_seconds, video_codec, "
                    "video_frame_count FROM photos"
                )
            ).one() == (7, 0, None, None, 0)
            assert connection.execute(
                text(
                    "SELECT id, is_video, video_duration_seconds, video_codec, "
                    "video_frame_count FROM inbox_items"
                )
            ).one() == (11, 0, None, None, 0)
    finally:
        engine.dispose()


def test_inbox_location_metadata_migration_is_idempotent() -> None:
    engine = create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.execute(text("CREATE TABLE inbox_items (id INTEGER PRIMARY KEY)"))
            connection.execute(text("INSERT INTO inbox_items (id) VALUES (11)"))

        ensure_inbox_location_metadata_columns(engine)
        ensure_inbox_location_metadata_columns(engine)

        columns = {
            column["name"] for column in inspect(engine).get_columns("inbox_items")
        }
        assert columns == {"id", "latitude", "longitude"}
        with engine.connect() as connection:
            assert connection.execute(
                text("SELECT id, latitude, longitude FROM inbox_items")
            ).one() == (11, None, None)
    finally:
        engine.dispose()


def test_video_storyboard_fingerprint_migration_is_idempotent() -> None:
    engine = create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.execute(text("CREATE TABLE photo_fingerprints (id INTEGER PRIMARY KEY)"))
            connection.execute(text("CREATE TABLE inbox_items (id INTEGER PRIMARY KEY)"))
            connection.execute(text("INSERT INTO photo_fingerprints (id) VALUES (7)"))
            connection.execute(text("INSERT INTO inbox_items (id) VALUES (11)"))

        ensure_video_storyboard_fingerprint_columns(engine)
        ensure_video_storyboard_fingerprint_columns(engine)

        for table_name, existing_id in (
            ("photo_fingerprints", 7),
            ("inbox_items", 11),
        ):
            columns = {
                column["name"] for column in inspect(engine).get_columns(table_name)
            }
            assert columns == {"id", "storyboard_fingerprints"}
            with engine.connect() as connection:
                assert connection.execute(
                    text(
                        f"SELECT id, storyboard_fingerprints FROM {table_name}"
                    )
                ).one() == (existing_id, None)
    finally:
        engine.dispose()
