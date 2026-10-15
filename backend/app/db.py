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


def ensure_photo_processing_error_column(bind: Engine) -> None:
    columns = {column["name"] for column in inspect(bind).get_columns("photos")}
    if "processing_error" not in columns:
        with bind.begin() as connection:
            connection.execute(text("ALTER TABLE photos ADD COLUMN processing_error TEXT"))
