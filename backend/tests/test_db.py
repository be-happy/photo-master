from sqlalchemy import create_engine, inspect, text
from sqlalchemy.pool import StaticPool

from app.db import (
    ensure_inbox_file_action_trash_path_column,
    ensure_photo_processing_error_column,
    ensure_scan_pipeline_columns,
    ensure_scan_scope_column,
    ensure_scan_warning_column,
    ensure_visual_fingerprint_columns,
)


def test_startup_columns_are_added_to_existing_tables() -> None:
    engine = create_engine("sqlite://", poolclass=StaticPool)
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE photos (id VARCHAR(36) PRIMARY KEY)"))
        connection.execute(text("CREATE TABLE scans (id VARCHAR(36) PRIMARY KEY)"))
        connection.execute(text("CREATE TABLE inbox_scans (id VARCHAR(36) PRIMARY KEY)"))
        connection.execute(
            text("CREATE TABLE photo_fingerprints (photo_id VARCHAR(36) PRIMARY KEY)")
        )
        connection.execute(text("CREATE TABLE inbox_items (id VARCHAR(36) PRIMARY KEY)"))
        connection.execute(
            text(
                "CREATE TABLE inbox_file_actions "
                "(id VARCHAR(36) PRIMARY KEY, relative_path VARCHAR(4096))"
            )
        )
        connection.execute(
            text("CREATE TABLE inbox_matches (inbox_item_id VARCHAR(36), photo_id VARCHAR(36))")
        )

    ensure_photo_processing_error_column(engine)
    ensure_visual_fingerprint_columns(engine)
    ensure_inbox_file_action_trash_path_column(engine)
    ensure_scan_warning_column(engine)
    ensure_scan_pipeline_columns(engine)
    ensure_scan_scope_column(engine)

    photo_columns = {column["name"] for column in inspect(engine).get_columns("photos")}
    assert "processing_error" in photo_columns
    scan_columns = {column["name"] for column in inspect(engine).get_columns("scans")}
    assert "warning" in scan_columns
    assert {
        "items_total",
        "items_finished",
        "items_failed",
        "discovered_files",
        "traversal_complete",
        "scope_path",
    } <= scan_columns
    inbox_scan_columns = {
        column["name"] for column in inspect(engine).get_columns("inbox_scans")
    }
    assert {
        "possible_matches",
        "catalog_photos_total",
        "catalog_photos_finished",
        "items_total",
        "items_finished",
        "items_failed",
        "traversal_complete",
    } <= inbox_scan_columns
    for table_name in ("photo_fingerprints", "inbox_items"):
        columns = {column["name"] for column in inspect(engine).get_columns(table_name)}
        assert "visual_hash" in columns
        assert "visual_color_hash" in columns
        assert "visual_region_hashes" in columns
    match_columns = {
        column["name"] for column in inspect(engine).get_columns("inbox_matches")
    }
    assert "distance" in match_columns
    action_columns = {
        column["name"] for column in inspect(engine).get_columns("inbox_file_actions")
    }
    assert "trash_relative_path" in action_columns
    engine.dispose()
