from sqlalchemy import Engine, create_engine, inspect, text
from sqlalchemy.orm import DeclarativeBase, sessionmaker

from app.config import get_settings


class Base(DeclarativeBase):
    pass


settings = get_settings()
engine = create_engine(
    settings.database_url,
    connect_args={"check_same_thread": False}
    if settings.database_url.startswith("sqlite")
    else {},
)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)


def init_db() -> None:
    from app import models  # noqa: F401

    Base.metadata.create_all(bind=engine)
    ensure_photo_processing_error_column(engine)
    ensure_visual_fingerprint_columns(engine)
    ensure_inbox_file_action_trash_path_column(engine)
    ensure_scan_warning_column(engine)
    ensure_scan_pipeline_columns(engine)
    ensure_scan_scope_column(engine)
    ensure_video_metadata_columns(engine)
    ensure_video_storyboard_fingerprint_columns(engine)


def ensure_photo_processing_error_column(bind: Engine) -> None:
    columns = {column["name"] for column in inspect(bind).get_columns("photos")}
    if "processing_error" not in columns:
        with bind.begin() as connection:
            connection.execute(text("ALTER TABLE photos ADD COLUMN processing_error TEXT"))


def ensure_visual_fingerprint_columns(bind: Engine) -> None:
    columns_to_add = (
        ("photo_fingerprints", "visual_hash", "VARCHAR(135)"),
        ("photo_fingerprints", "visual_color_hash", "VARCHAR(48)"),
        ("photo_fingerprints", "visual_region_hashes", "TEXT"),
        ("inbox_items", "visual_hash", "VARCHAR(135)"),
        ("inbox_items", "visual_color_hash", "VARCHAR(48)"),
        ("inbox_items", "visual_region_hashes", "TEXT"),
        ("inbox_matches", "distance", "INTEGER"),
    )
    for table_name, column_name, column_type in columns_to_add:
        columns = {column["name"] for column in inspect(bind).get_columns(table_name)}
        if column_name not in columns:
            with bind.begin() as connection:
                connection.execute(
                    text(
                        f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_type}"
                    )
                )


def ensure_inbox_file_action_trash_path_column(bind: Engine) -> None:
    columns = {
        column["name"] for column in inspect(bind).get_columns("inbox_file_actions")
    }
    if "trash_relative_path" not in columns:
        with bind.begin() as connection:
            connection.execute(
                text(
                    "ALTER TABLE inbox_file_actions "
                    "ADD COLUMN trash_relative_path VARCHAR(4096)"
                )
            )


def ensure_scan_warning_column(bind: Engine) -> None:
    columns = {column["name"] for column in inspect(bind).get_columns("scans")}
    if "warning" not in columns:
        with bind.begin() as connection:
            connection.execute(text("ALTER TABLE scans ADD COLUMN warning TEXT"))


def ensure_scan_pipeline_columns(bind: Engine) -> None:
    columns_to_add = {
        "scans": (
            ("items_total", "INTEGER NOT NULL DEFAULT 0"),
            ("items_finished", "INTEGER NOT NULL DEFAULT 0"),
            ("items_failed", "INTEGER NOT NULL DEFAULT 0"),
            ("discovered_files", "INTEGER NOT NULL DEFAULT 0"),
            ("traversal_complete", "BOOLEAN NOT NULL DEFAULT FALSE"),
        ),
        "inbox_scans": (
            ("possible_matches", "INTEGER NOT NULL DEFAULT 0"),
            ("catalog_photos_total", "INTEGER NOT NULL DEFAULT 0"),
            ("catalog_photos_finished", "INTEGER NOT NULL DEFAULT 0"),
            ("items_total", "INTEGER NOT NULL DEFAULT 0"),
            ("items_finished", "INTEGER NOT NULL DEFAULT 0"),
            ("items_failed", "INTEGER NOT NULL DEFAULT 0"),
            ("traversal_complete", "BOOLEAN NOT NULL DEFAULT FALSE"),
        ),
    }
    for table_name, additions in columns_to_add.items():
        columns = {column["name"] for column in inspect(bind).get_columns(table_name)}
        for column_name, column_type in additions:
            if column_name not in columns:
                with bind.begin() as connection:
                    connection.execute(
                        text(
                            f"ALTER TABLE {table_name} ADD COLUMN "
                            f"{column_name} {column_type}"
                        )
                    )


def ensure_scan_scope_column(bind: Engine) -> None:
    columns = {column["name"] for column in inspect(bind).get_columns("scans")}
    if "scope_path" not in columns:
        with bind.begin() as connection:
            connection.execute(text("ALTER TABLE scans ADD COLUMN scope_path VARCHAR(4096)"))


def ensure_video_metadata_columns(bind: Engine) -> None:
    columns_to_add = {
        "photos": (
            ("is_video", "BOOLEAN NOT NULL DEFAULT FALSE"),
            ("video_duration_seconds", "FLOAT"),
            ("video_codec", "VARCHAR(100)"),
            ("video_frame_count", "INTEGER NOT NULL DEFAULT 0"),
        ),
        "inbox_items": (
            ("is_video", "BOOLEAN NOT NULL DEFAULT FALSE"),
            ("video_duration_seconds", "FLOAT"),
            ("video_codec", "VARCHAR(100)"),
            ("video_frame_count", "INTEGER NOT NULL DEFAULT 0"),
        ),
    }
    for table_name, additions in columns_to_add.items():
        columns = {column["name"] for column in inspect(bind).get_columns(table_name)}
        for column_name, column_type in additions:
            if column_name not in columns:
                with bind.begin() as connection:
                    connection.execute(
                        text(
                            f"ALTER TABLE {table_name} ADD COLUMN "
                            f"{column_name} {column_type}"
                        )
                    )


def ensure_video_storyboard_fingerprint_columns(bind: Engine) -> None:
    for table_name in ("photo_fingerprints", "inbox_items"):
        columns = {column["name"] for column in inspect(bind).get_columns(table_name)}
        if "storyboard_fingerprints" not in columns:
            with bind.begin() as connection:
                connection.execute(
                    text(
                        f"ALTER TABLE {table_name} "
                        "ADD COLUMN storyboard_fingerprints TEXT"
                    )
                )
