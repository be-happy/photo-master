import os
import shutil
import stat
from pathlib import Path
from typing import Callable
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import AppSetting, InboxItem, Photo

_SHARDING_MIGRATION_KEY = "preview_sharding_migration_root"


def library_preview_path(root: Path, photo_id: UUID) -> Path:
    photo_id_text = str(photo_id)
    return root / photo_id_text[:2] / f"{photo_id_text}.jpg"


def inbox_preview_path(root: Path, item_id: UUID) -> Path:
    item_id_text = str(item_id)
    return root / "inbox" / item_id_text[:2] / f"{item_id_text}.jpg"


def storyboard_preview_path(root: Path, photo_id: UUID, frame_index: int) -> Path:
    photo_id_text = str(photo_id)
    if frame_index == 0:
        return library_preview_path(root, photo_id)
    return root / photo_id_text[:2] / f"{photo_id_text}-frame-{frame_index}.jpg"


def inbox_storyboard_preview_path(
    root: Path, item_id: UUID, frame_index: int
) -> Path:
    item_id_text = str(item_id)
    if frame_index == 0:
        return inbox_preview_path(root, item_id)
    return root / "inbox" / item_id_text[:2] / f"{item_id_text}-frame-{frame_index}.jpg"


def _path_exists(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def _move_preview_no_overwrite(source: Path, destination: Path) -> None:
    source_stat = source.lstat()
    if not stat.S_ISREG(source_stat.st_mode):
        raise ValueError(f"Legacy preview is not a regular file: {source}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        descriptor = os.open(
            destination,
            os.O_CREAT | os.O_EXCL | os.O_WRONLY,
            stat.S_IMODE(source_stat.st_mode),
        )
    except FileExistsError:
        raise FileExistsError(
            f"Cannot migrate preview because destination already exists: {destination}"
        ) from None
    try:
        with os.fdopen(descriptor, "wb") as output, source.open("rb") as original:
            shutil.copyfileobj(original, output)
            output.flush()
            os.fsync(output.fileno())
        shutil.copystat(source, destination, follow_symlinks=False)
        current_stat = source.stat()
        if (current_stat.st_size, current_stat.st_mtime_ns) != (
            source_stat.st_size,
            source_stat.st_mtime_ns,
        ):
            raise OSError(f"Legacy preview changed during migration: {source}")
        source.unlink()
    except Exception:
        destination.unlink(missing_ok=True)
        raise


def migrate_flat_previews(
    session_factory: Callable[[], Session],
    root: Path,
) -> None:
    root_path = root.resolve()
    with session_factory() as db:
        migration = db.get(AppSetting, _SHARDING_MIGRATION_KEY)
        if migration is not None and migration.value == str(root_path):
            return

        for model, path_builder, legacy_directory in (
            (Photo, library_preview_path, root),
            (InboxItem, inbox_preview_path, root / "inbox"),
        ):
            rows = db.execute(
                select(model.id, model.thumbnail_path).where(
                    model.thumbnail_path.is_not(None)
                )
            ).all()
            for item_id, stored_path in rows:
                destination = path_builder(root, item_id)
                source = legacy_directory / f"{item_id}.jpg"
                if _path_exists(source):
                    try:
                        _move_preview_no_overwrite(source, destination)
                    except (OSError, ValueError) as error:
                        raise RuntimeError(
                            f"Could not migrate preview {source} to {destination}: {error}"
                        ) from error
                if stored_path != str(destination):
                    db.execute(
                        model.__table__.update()
                        .where(model.id == item_id)
                        .values(thumbnail_path=str(destination))
                    )

            try:
                with os.scandir(legacy_directory) as entries:
                    legacy_files = [
                        legacy_directory / entry.name
                        for entry in entries
                        if entry.name.endswith(".jpg")
                    ]
            except FileNotFoundError:
                legacy_files = []

            for source in legacy_files:
                try:
                    item_id = UUID(source.stem)
                except ValueError:
                    continue
                destination = path_builder(root, item_id)
                try:
                    _move_preview_no_overwrite(source, destination)
                except (OSError, ValueError) as error:
                    raise RuntimeError(
                        f"Could not migrate preview {source} to {destination}: {error}"
                    ) from error
                db.execute(
                    model.__table__.update()
                    .where(model.id == item_id)
                    .values(thumbnail_path=str(destination))
                )
            for item_id in db.scalars(
                select(model.id).where(model.thumbnail_path.is_(None))
            ):
                destination = path_builder(root, item_id)
                if _path_exists(destination):
                    db.execute(
                        model.__table__.update()
                        .where(model.id == item_id)
                        .values(thumbnail_path=str(destination))
                    )

        if migration is None:
            migration = AppSetting(key=_SHARDING_MIGRATION_KEY, value=str(root_path))
            db.add(migration)
        else:
            migration.value = str(root_path)
        db.commit()
