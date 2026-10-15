from sqlalchemy import create_engine, inspect, text
from sqlalchemy.pool import StaticPool

from app.db import ensure_photo_processing_error_column


def test_processing_error_column_is_added_to_existing_photo_table() -> None:
    engine = create_engine("sqlite://", poolclass=StaticPool)
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE photos (id VARCHAR(36) PRIMARY KEY)"))

    ensure_photo_processing_error_column(engine)

    columns = {column["name"] for column in inspect(engine).get_columns("photos")}
    assert "processing_error" in columns
    engine.dispose()
