from __future__ import annotations

from datetime import datetime
import hashlib
import io
import http.client
import json
import os
from pathlib import PurePosixPath
import stat
import tempfile
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit, urlunsplit
from urllib.request import Request, urlopen
from uuid import UUID, uuid4
from zipfile import ZIP_STORED, BadZipFile, ZipFile

from sqlalchemy import delete, event, func, select
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import set_committed_value

from app.config import get_settings
from app.models import (
    AppSetting,
    InboxItem,
    InboxMatch,
    InboxScan,
    Photo,
    PhotoFingerprint,
    PhotoVisualBucket,
    PhotoVisualRegionBucket,
    Source,
    SyncChange,
    SyncEntityState,
    SyncNode,
    UnsupportedFile,
)
from app.previews import library_preview_path, storyboard_preview_path

_SEED_SETTING = "catalog_sync_seeded_v1"
_SYNC_TYPES = (Photo, PhotoFingerprint, UnsupportedFile)
SYNC_JSON_REQUEST_LIMIT = 8 * 1024 * 1024
SYNC_JSON_RESPONSE_LIMIT = 8 * 1024 * 1024
SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION = 1


class SyncPathError(ValueError):
    pass


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def entity_key_digest(entity_key: str) -> str:
    return hashlib.sha256(entity_key.encode("utf-8")).hexdigest()


def _parse_json(value: str) -> Any:
    return json.loads(value)


def _normalize_photo_payload(payload: dict[str, Any] | None) -> dict[str, Any] | None:
    if payload is None:
        return None
    captured_at = payload.get("captured_at")
    if not isinstance(captured_at, str):
        return payload
    try:
        parsed = datetime.fromisoformat(captured_at)
    except ValueError:
        return payload
    if parsed.utcoffset() is None:
        return payload
    # EXIF capture dates are wall-clock values; Photo.captured_at is timezone-naive.
    normalized = dict(payload)
    normalized["captured_at"] = parsed.replace(tzinfo=None).isoformat()
    return normalized


def _node(db: Session) -> SyncNode:
    node = db.get(SyncNode, 1)
    if node is None:
        node = next(
            (
                pending
                for pending in db.new
                if isinstance(pending, SyncNode) and pending.id == 1
            ),
            None,
        )
    if node is None:
        node = SyncNode(id=1, node_id=uuid4(), sequence=0)
        db.add(node)
    elif node not in db.new:
        row = db.connection().execute(
            select(SyncNode.node_id, SyncNode.sequence)
            .where(SyncNode.id == 1)
            .with_for_update()
        ).one_or_none()
        if row is None:
            raise RuntimeError(
                "The local sync node disappeared during sequence allocation."
            )
        if not db.is_modified(node, include_collections=False):
            set_committed_value(node, "node_id", row.node_id)
            set_committed_value(node, "sequence", row.sequence)
    return node


def _relative_path(file_path: str, root_path: str) -> str:
    try:
        relative = PurePosixPath(file_path).relative_to(PurePosixPath(root_path))
    except ValueError as error:
        raise SyncPathError(f"Catalog path is outside its source root: {file_path}") from error
    if not relative.parts or any(part in {"", ".", ".."} for part in relative.parts):
        raise SyncPathError(f"Invalid Library-relative path: {file_path}")
    return relative.as_posix()


def _photo_key_and_payload(db: Session, photo: Photo) -> tuple[str, dict[str, Any]]:
    source = db.get(Source, photo.source_id)
    if source is None:
        source = next(
            (
                pending
                for pending in db.new
                if isinstance(pending, Source) and pending.id == photo.source_id
            ),
            None,
        )
    if source is None:
        raise ValueError(f"Photo {photo.id} has no catalog source")
    relative_path = _relative_path(photo.file_path, source.root_path)
    return (
        f"photo:{relative_path}",
        {
            "photo_id": str(photo.id),
            "relative_path": relative_path,
            "file_name": photo.file_name,
            "file_size": photo.file_size,
            "modified_at": photo.modified_at.isoformat() if photo.modified_at else None,
            "is_video": photo.is_video,
            "video_duration_seconds": photo.video_duration_seconds,
            "video_codec": photo.video_codec,
            "video_frame_count": photo.video_frame_count,
            "captured_at": photo.captured_at.isoformat() if photo.captured_at else None,
            "camera_make": photo.camera_make,
            "camera_model": photo.camera_model,
            "lens_model": photo.lens_model,
            "width": photo.width,
            "height": photo.height,
            "latitude": photo.latitude,
            "longitude": photo.longitude,
        },
    )


def _fingerprint_key_and_payload(
    db: Session, fingerprint: PhotoFingerprint
) -> tuple[str, dict[str, Any]]:
    photo = db.get(Photo, fingerprint.photo_id)
    if photo is None:
        photo = next(
            (
                persistent
                for persistent in db.identity_map.values()
                if isinstance(persistent, Photo)
                and persistent.id == fingerprint.photo_id
            ),
            None,
        )
    if photo is None:
        photo = next(
            (
                pending
                for pending in db.new
                if isinstance(pending, Photo) and pending.id == fingerprint.photo_id
            ),
            None,
        )
    if photo is None:
        photo = db.scalar(select(Photo).where(Photo.id == fingerprint.photo_id))
    if photo is None:
        raise ValueError(f"Fingerprint {fingerprint.photo_id} has no catalog photo")
    _, photo_payload = _photo_key_and_payload(db, photo)
    return (
        f"fingerprint:{photo_payload['relative_path']}",
        {
            "relative_path": photo_payload["relative_path"],
            "file_size": fingerprint.file_size,
            "modified_ns": fingerprint.modified_ns,
            "sha256": fingerprint.sha256,
            "visual_hash": fingerprint.visual_hash,
            "visual_color_hash": fingerprint.visual_color_hash,
            "visual_region_hashes": fingerprint.visual_region_hashes,
            "storyboard_fingerprints": fingerprint.storyboard_fingerprints,
        },
    )


def _unsupported_key_and_payload(
    unsupported: UnsupportedFile,
) -> tuple[str, dict[str, Any]]:
    return (
        f"unsupported:{unsupported.relative_path}",
        {
            "relative_path": unsupported.relative_path,
            "extension": unsupported.extension,
            "file_size": unsupported.file_size,
            "modified_ns": unsupported.modified_ns,
        },
    )


def _entity_for(obj: Any, db: Session) -> tuple[str, str, dict[str, Any]] | None:
    try:
        if isinstance(obj, Photo):
            key, payload = _photo_key_and_payload(db, obj)
            return "photo", key, payload
        if isinstance(obj, PhotoFingerprint):
            key, payload = _fingerprint_key_and_payload(db, obj)
            return "fingerprint", key, payload
        if isinstance(obj, UnsupportedFile) and obj.location == "library":
            key, payload = _unsupported_key_and_payload(obj)
            return "unsupported", key, payload
    except SyncPathError:
        return None
    return None


def _allocate_sequence(db: Session, node: SyncNode) -> int:
    node.sequence += 1
    return node.sequence


def record_change(
    db: Session,
    *,
    entity_type: str,
    entity_key: str,
    payload: dict[str, Any] | None,
    deleted: bool = False,
    version: dict[str, int] | None = None,
    origin_node_id: UUID | None = None,
    origin_sequence: int | None = None,
    known_state: SyncEntityState | None = None,
    state_known: bool = False,
) -> SyncChange | None:
    state = known_state if state_known else db.get(SyncEntityState, entity_key)
    if not deleted and entity_type == "photo":
        payload = _normalize_photo_payload(payload)
    encoded_payload = None if deleted else _json(payload or {})
    if version is None:
        if state is not None and state.payload == encoded_payload and state.deleted == deleted:
            return None
        node = _node(db)
        current_version = _parse_json(state.version) if state is not None else {}
        current_version[str(node.node_id)] = int(current_version.get(str(node.node_id), 0)) + 1
        version = current_version
        origin_node_id = node.node_id
        origin_sequence = _allocate_sequence(db, node)
        local_sequence = origin_sequence
    else:
        node = _node(db)
        local_sequence = _allocate_sequence(db, node)
        if origin_node_id is None:
            origin_node_id = node.node_id
            origin_sequence = local_sequence
        else:
            if origin_sequence is None:
                raise ValueError("Imported sync changes must identify their origin")
            existing = db.scalar(
                select(SyncChange.sequence).where(
                    SyncChange.origin_node_id == origin_node_id,
                    SyncChange.origin_sequence == origin_sequence,
                )
            )
            if existing is not None:
                node.sequence -= 1
                return None

    sequence = local_sequence
    if state is None:
        state = SyncEntityState(
            entity_key=entity_key,
            entity_type=entity_type,
            payload=encoded_payload,
            version=_json(version),
            deleted=deleted,
            last_sequence=sequence,
        )
        db.add(state)
    else:
        state.entity_type = entity_type
        state.payload = encoded_payload
        state.version = _json(version)
        state.deleted = deleted
        state.last_sequence = sequence

    change = SyncChange(
        sequence=sequence,
        origin_node_id=origin_node_id,
        origin_sequence=origin_sequence,
        entity_key=entity_key,
        entity_type=entity_type,
        payload=encoded_payload,
        version=_json(version),
        deleted=deleted,
    )
    db.add(change)
    return change


def _before_flush(db: Session, _flush_context: Any, _instances: Any) -> None:
    if db.info.get("catalog_sync_importing"):
        return
    pending_fingerprints = [
        obj
        for obj in (*db.new, *db.dirty)
        if isinstance(obj, PhotoFingerprint)
        and db.is_modified(obj, include_collections=False)
    ]
    if pending_fingerprints:
        db.info.setdefault("sync_pending_fingerprints", []).extend(
            fingerprint
            for fingerprint in pending_fingerprints
            if fingerprint not in db.info.get("sync_pending_fingerprints", [])
        )
    changes = [
        (obj, obj in db.deleted)
        for obj in (*db.new, *db.dirty, *db.deleted)
        if isinstance(obj, _SYNC_TYPES)
        and (not isinstance(obj, PhotoFingerprint) or obj in db.deleted)
        and (obj in db.new or obj in db.deleted or db.is_modified(obj, include_collections=False))
    ]
    for obj, _deleted in changes:
        if isinstance(obj, Photo) and obj.id is None:
            obj.id = uuid4()
        if isinstance(obj, UnsupportedFile) and obj.id is None:
            obj.id = uuid4()
    changes.sort(
        key=lambda change: 0
        if isinstance(change[0], Photo)
        else 1
        if isinstance(change[0], PhotoFingerprint)
        else 2
    )
    for obj, deleted in changes:
        if isinstance(obj, Photo) and obj.source_id is None:
            source = next(
                (
                    candidate
                    for candidate in db.new
                    if isinstance(candidate, Source)
                    and candidate.root_path
                    == str(get_settings().photo_root.resolve())
                ),
                None,
            )
            if source is not None:
                if source.id is None:
                    source.id = uuid4()
                obj.source_id = source.id
        entity = _entity_for(obj, db)
        if entity is None:
            continue
        entity_type, key, payload = entity
        if deleted:
            record_change(
                db,
                entity_type=entity_type,
                entity_key=key,
                payload=None,
                deleted=True,
            )
        else:
            record_change(
                db,
                entity_type=entity_type,
                entity_key=key,
                payload=payload,
            )


def _after_flush_postexec(db: Session, _flush_context: Any) -> None:
    if db.info.get("catalog_sync_importing"):
        db.info.pop("sync_pending_fingerprints", None)
        return
    fingerprints = db.info.pop("sync_pending_fingerprints", [])
    deferred = []
    for fingerprint in fingerprints:
        if db.get(Photo, fingerprint.photo_id) is None:
            deferred.append(fingerprint)
            continue
        entity = _entity_for(fingerprint, db)
        if entity is None:
            continue
        entity_type, key, payload = entity
        record_change(
            db,
            entity_type=entity_type,
            entity_key=key,
            payload=payload,
        )
    if deferred:
        db.info["sync_pending_fingerprints"] = deferred


def record_unsupported_tombstone(db: Session, unsupported: UnsupportedFile) -> None:
    if unsupported.location != "library":
        return
    key, _ = _unsupported_key_and_payload(unsupported)
    record_change(
        db,
        entity_type="unsupported",
        entity_key=key,
        payload=None,
        deleted=True,
    )


def record_fingerprint_tombstone(
    db: Session, fingerprint: PhotoFingerprint
) -> None:
    entity = _entity_for(fingerprint, db)
    if entity is None:
        return
    entity_type, entity_key, _payload = entity
    record_change(
        db,
        entity_type=entity_type,
        entity_key=entity_key,
        payload=None,
        deleted=True,
    )


def install_sync_tracking() -> None:
    if not event.contains(Session, "before_flush", _before_flush):
        event.listen(Session, "before_flush", _before_flush)
    if not event.contains(Session, "after_flush_postexec", _after_flush_postexec):
        event.listen(Session, "after_flush_postexec", _after_flush_postexec)


def node_identity(db: Session) -> tuple[UUID, int]:
    node = _node(db)
    db.flush()
    return node.node_id, node.sequence


def _seed_entities(
    db: Session,
    entities: list[tuple[str, str, dict[str, Any]]],
) -> None:
    if not entities:
        return
    states = db.scalars(
        select(SyncEntityState).where(
            SyncEntityState.entity_key.in_([entity[1] for entity in entities])
        )
    ).all()
    state_by_key = {state.entity_key: state for state in states}
    for entity_type, entity_key, payload in entities:
        record_change(
            db,
            entity_type=entity_type,
            entity_key=entity_key,
            payload=payload,
            known_state=state_by_key.get(entity_key),
            state_known=True,
        )


def seed_catalog_batch(db: Session, batch_size: int = 500) -> dict[str, Any]:
    if batch_size < 1:
        raise ValueError("Catalog seed batch size must be positive")
    marker = db.scalar(
        select(AppSetting)
        .where(AppSetting.key == _SEED_SETTING)
        .with_for_update()
    )
    if marker is not None and marker.value == "complete":
        return {"complete": True, "phase": "complete", "processed": 0, "total": 0}
    if marker is None:
        progress = {
            "phase": "photos",
            "last_id": None,
            "processed": 0,
            "total": db.scalar(select(func.count()).select_from(Photo))
            + db.scalar(
                select(func.count()).select_from(UnsupportedFile).where(
                    UnsupportedFile.location == "library"
                )
            ),
        }
        marker = AppSetting(key=_SEED_SETTING, value=_json(progress))
        db.add(marker)
    else:
        try:
            progress = json.loads(marker.value)
        except json.JSONDecodeError as error:
            raise RuntimeError("Catalog sync seed progress is invalid") from error
        if not isinstance(progress, dict) or progress.get("phase") not in {
            "photos",
            "unsupported",
        }:
            raise RuntimeError("Catalog sync seed progress is invalid")

    if progress["phase"] == "photos":
        statement = (
            select(Photo, Source, PhotoFingerprint)
            .join(Source, Source.id == Photo.source_id)
            .outerjoin(PhotoFingerprint, PhotoFingerprint.photo_id == Photo.id)
            .order_by(Photo.id)
            .limit(max(1, batch_size // 2))
        )
        if progress["last_id"] is not None:
            statement = statement.where(Photo.id > UUID(progress["last_id"]))
        rows = db.execute(statement).all()
        if rows:
            entities = []
            for photo, _source, fingerprint in rows:
                photo_entity = _entity_for(photo, db)
                if photo_entity is not None:
                    entities.append(photo_entity)
                if fingerprint is not None:
                    fingerprint_entity = _entity_for(fingerprint, db)
                    if fingerprint_entity is not None:
                        entities.append(fingerprint_entity)
            _seed_entities(db, entities)
            progress["last_id"] = str(rows[-1][0].id)
            progress["processed"] += len(rows)
        else:
            progress["phase"] = "unsupported"
            progress["last_id"] = None
    else:
        statement = (
            select(UnsupportedFile)
            .where(UnsupportedFile.location == "library")
            .order_by(UnsupportedFile.id)
            .limit(batch_size)
        )
        if progress["last_id"] is not None:
            statement = statement.where(
                UnsupportedFile.id > UUID(progress["last_id"])
            )
        unsupported = db.scalars(statement).all()
        if unsupported:
            _seed_entities(
                db,
                [
                    entity
                    for item in unsupported
                    if (entity := _entity_for(item, db)) is not None
                ],
            )
            progress["last_id"] = str(unsupported[-1].id)
            progress["processed"] += len(unsupported)
        else:
            progress["phase"] = "complete"
            progress["last_id"] = None

    if progress["phase"] == "complete":
        marker.value = "complete"
    else:
        marker.value = _json(progress)
    db.commit()
    return {
        "complete": progress["phase"] == "complete",
        "phase": progress["phase"],
        "processed": progress["processed"],
        "total": progress["total"],
    }


def seed_catalog(db: Session, batch_size: int = 500) -> None:
    while not seed_catalog_batch(db, batch_size)["complete"]:
        pass


def change_to_dict(change: SyncChange) -> dict[str, Any]:
    payload = _parse_json(change.payload) if change.payload else None
    if change.entity_type == "photo":
        payload = _normalize_photo_payload(payload)
    return {
        "sequence": change.sequence,
        "origin_node_id": str(change.origin_node_id),
        "origin_sequence": change.origin_sequence,
        "entity_key": change.entity_key,
        "entity_type": change.entity_type,
        "payload": payload,
        "version": _parse_json(change.version),
        "deleted": change.deleted,
    }


def validate_remote_url(value: str) -> str:
    parsed = urlsplit(value.strip())
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or parsed.path not in {"", "/"}
    ):
        raise ValueError("Peer URL must be an HTTP(S) origin without credentials or a path")
    return urlunsplit((parsed.scheme, parsed.netloc, "", "", "")).rstrip("/")


def remote_request(
    base_url: str,
    token: str,
    path: str,
    *,
    requester_node_id: UUID | None = None,
    method: str = "GET",
    body: dict[str, Any] | None = None,
    timeout: float = 45,
) -> Any:
    safe_base_url = validate_remote_url(base_url)
    encoded = _json(body).encode() if body is not None else None
    if encoded is not None and len(encoded) > SYNC_JSON_REQUEST_LIMIT:
        raise RuntimeError("Sync request exceeds the 8 MiB limit")
    request = Request(
        f"{safe_base_url}{path}",
        data=encoded,
        method=method,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            **(
                {
                    "X-Sync-Node-ID": str(requester_node_id),
                    "X-Sync-Catalog-Protocol": str(
                        SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION
                    ),
                }
                if requester_node_id is not None
                else {}
            ),
            **({"Content-Type": "application/json"} if encoded is not None else {}),
        },
    )
    try:
        with urlopen(request, timeout=timeout) as response:
            payload = response.read(SYNC_JSON_RESPONSE_LIMIT + 1)
            if len(payload) > SYNC_JSON_RESPONSE_LIMIT:
                raise RuntimeError("Peer sync response exceeds the 8 MiB limit")
            return json.loads(payload)
    except HTTPError as error:
        details = error.read(2048).decode("utf-8", errors="replace")
        try:
            detail = json.loads(details).get("detail", details)
        except (json.JSONDecodeError, AttributeError):
            detail = details
        raise RuntimeError(f"Peer sync request failed ({error.code}): {detail}") from error
    except (URLError, TimeoutError, http.client.HTTPException, OSError) as error:
        raise RuntimeError(f"Could not reach sync peer: {error}") from error


def remote_request_bytes(
    base_url: str,
    token: str,
    path: str,
    *,
    requester_node_id: UUID | None = None,
    body: bytes,
    content_type: str,
    timeout: float = 90,
) -> bytes:
    safe_base_url = validate_remote_url(base_url)
    request = Request(
        f"{safe_base_url}{path}",
        data=body,
        method="POST",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": content_type,
            "Accept": "application/json",
            **(
                {
                    "X-Sync-Node-ID": str(requester_node_id),
                    "X-Sync-Catalog-Protocol": str(
                        SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION
                    ),
                }
                if requester_node_id is not None
                else {}
            ),
        },
    )
    try:
        with urlopen(request, timeout=timeout) as response:
            return response.read(50 * 1024 * 1024 + 1)
    except HTTPError as error:
        details = error.read(2048).decode("utf-8", errors="replace")
        try:
            detail = json.loads(details).get("detail", details)
        except (json.JSONDecodeError, AttributeError):
            detail = details
        raise RuntimeError(f"Peer sync request failed ({error.code}): {detail}") from error
    except (URLError, TimeoutError, http.client.HTTPException, OSError) as error:
        raise RuntimeError(f"Could not reach sync peer: {error}") from error


def build_preview_archive(db: Session, photo_ids: list[UUID]) -> bytes:
    settings = get_settings()
    photos = db.scalars(select(Photo).where(Photo.id.in_(photo_ids))).all()
    if len(photos) != len(set(photo_ids)):
        raise ValueError("A requested sync preview photo does not exist")
    archive_buffer = io.BytesIO()
    total_bytes = 0
    with ZipFile(archive_buffer, "w", compression=ZIP_STORED) as archive:
        for photo in photos:
            for frame in range(4):
                path = storyboard_preview_path(settings.preview_root, photo.id, frame)
                try:
                    info = path.lstat()
                except FileNotFoundError:
                    continue
                if not stat.S_ISREG(info.st_mode):
                    raise ValueError(f"Managed preview is not a regular file: {path.name}")
                total_bytes += info.st_size
                if total_bytes > 50 * 1024 * 1024:
                    raise ValueError("Preview batch exceeds the 50 MiB transfer limit")
                archive.writestr(
                    f"{photo.id}/{frame}.jpg",
                    path.read_bytes(),
                )
    return archive_buffer.getvalue()


def apply_preview_archive(
    db: Session,
    archive_bytes: bytes,
    mapping: dict[str, str],
) -> int:
    if len(archive_bytes) > 50 * 1024 * 1024:
        raise ValueError("Preview archive exceeds the 50 MiB transfer limit")
    validated_mapping = {
        str(UUID(remote_id)): _validated_relative_path(relative_path)
        for remote_id, relative_path in mapping.items()
    }
    settings = get_settings()
    written = 0
    total_uncompressed = 0
    try:
        archive = ZipFile(io.BytesIO(archive_bytes))
    except BadZipFile as error:
        raise ValueError("Peer returned an invalid preview archive") from error
    with archive:
        if len(archive.infolist()) > 400:
            raise ValueError("Preview archive contains too many files")
        for entry in archive.infolist():
            path = PurePosixPath(entry.filename)
            if (
                path.is_absolute()
                or len(path.parts) != 2
                or path.parts[0] not in validated_mapping
                or not path.parts[1].endswith(".jpg")
            ):
                raise ValueError("Preview archive contains an unsafe filename")
            try:
                frame = int(path.parts[1][:-4])
            except ValueError as error:
                raise ValueError("Preview archive has an invalid frame index") from error
            if not 0 <= frame <= 3 or entry.file_size > 15 * 1024 * 1024:
                raise ValueError("Preview archive contains an invalid frame")
            total_uncompressed += entry.file_size
            if total_uncompressed > 50 * 1024 * 1024:
                raise ValueError("Preview archive exceeds the expanded size limit")
            content = archive.read(entry)
            if not content.startswith(b"\xff\xd8\xff"):
                raise ValueError("Synced preview is not a JPEG")
            photo = _photo_for_relative_path(
                db, validated_mapping[path.parts[0]]
            )
            if photo is None:
                raise ValueError("Preview has no corresponding local catalog photo")
            destination = storyboard_preview_path(
                settings.preview_root, photo.id, frame
            )
            destination.parent.mkdir(parents=True, exist_ok=True)
            descriptor, temporary_name = tempfile.mkstemp(
                prefix=".sync-preview-",
                suffix=".tmp",
                dir=destination.parent,
            )
            try:
                with os.fdopen(descriptor, "wb") as target:
                    target.write(content)
                    target.flush()
                    os.fsync(target.fileno())
                os.replace(temporary_name, destination)
            except Exception:
                try:
                    os.unlink(temporary_name)
                except FileNotFoundError:
                    pass
                raise
            if frame == 0:
                photo.thumbnail_path = str(destination)
                photo.processing_status = "complete"
                photo.processing_error = None
            written += 1
    return written


def read_change_page(
    db: Session,
    after: int,
    limit: int,
    through: int | None = None,
) -> list[dict[str, Any]]:
    statement = select(SyncChange).where(SyncChange.sequence > after)
    if through is not None:
        statement = statement.where(SyncChange.sequence <= through)
    changes = db.scalars(
        statement.order_by(SyncChange.sequence).limit(limit)
    ).all()
    return [change_to_dict(change) for change in changes]


def latest_changes(changes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    latest: dict[str, dict[str, Any]] = {}
    for change in changes:
        previous = latest.get(change["entity_key"])
        if previous is None or change["sequence"] > previous["sequence"]:
            latest[change["entity_key"]] = change
    return sorted(latest.values(), key=lambda change: change["sequence"])


def fetch_remote_changes(
    base_url: str,
    token: str,
    *,
    requester_node_id: UUID | None = None,
    after: int,
    through: int,
    batch_size: int = 500,
) -> list[dict[str, Any]]:
    changes: list[dict[str, Any]] = []
    cursor = after
    while cursor < through:
        query = urlencode({"after": cursor, "limit": batch_size})
        page = remote_request(
            base_url,
            token,
            f"/api/sync/changes?{query}",
            requester_node_id=requester_node_id,
        )
        page_changes = page.get("changes")
        if not isinstance(page_changes, list):
            raise RuntimeError("Peer returned an invalid sync change page")
        for raw_change in page_changes:
            changes.append(change_from_dict(raw_change))
        if not page_changes:
            break
        next_cursor = max(change["sequence"] for change in page_changes)
        if next_cursor <= cursor or next_cursor > through:
            raise RuntimeError("Peer returned an invalid sync cursor")
        cursor = next_cursor
    return latest_changes(changes)


def content_digest(change: dict[str, Any]) -> str:
    payload = change.get("payload")
    if payload:
        if change["entity_type"] == "photo":
            payload = _normalize_photo_payload(payload)
        ignored_fields = {
            "photo": {"photo_id", "modified_at"},
            "fingerprint": {"modified_ns", "storyboard_fingerprints"},
            "unsupported": {"modified_ns"},
        }.get(change["entity_type"], set())
        payload = {
            key: value
            for key, value in payload.items()
            if key not in ignored_fields
        }
    return hashlib.sha256(_json(payload).encode()).hexdigest()


def compare_versions(local: dict[str, int], remote: dict[str, int]) -> str:
    local_ge = all(int(local.get(key, 0)) >= int(value) for key, value in remote.items())
    remote_ge = all(int(remote.get(key, 0)) >= int(value) for key, value in local.items())
    if local_ge and remote_ge:
        return "equal"
    if local_ge:
        return "local"
    if remote_ge:
        return "remote"
    return "concurrent"


def current_change(db: Session, entity_key: str) -> dict[str, Any] | None:
    state = db.get(SyncEntityState, entity_key)
    if state is None:
        return None
    return {
        "entity_key": state.entity_key,
        "entity_type": state.entity_type,
        "payload": _parse_json(state.payload) if state.payload else None,
        "version": _parse_json(state.version),
        "deleted": state.deleted,
        "sequence": state.last_sequence,
    }


def change_from_dict(value: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("Sync change must be an object")
    required = {
        "sequence",
        "origin_node_id",
        "origin_sequence",
        "entity_key",
        "entity_type",
        "payload",
        "version",
        "deleted",
    }
    if not required <= value.keys():
        raise ValueError("Sync change is missing required fields")
    if not isinstance(value["entity_type"], str) or value["entity_type"] not in {
        "photo",
        "fingerprint",
        "unsupported",
    }:
        raise ValueError("Unsupported sync entity type")
    if not isinstance(value["version"], dict) or not all(
        isinstance(key, str)
        and isinstance(counter, int)
        and not isinstance(counter, bool)
        and counter >= 0
        for key, counter in value["version"].items()
    ):
        raise ValueError("Invalid sync version vector")
    if not isinstance(value["origin_node_id"], str):
        raise ValueError("Invalid origin node ID")
    try:
        UUID(value["origin_node_id"])
    except (AttributeError, TypeError, ValueError) as error:
        raise ValueError("Invalid origin node ID") from error
    if (
        not isinstance(value["sequence"], int)
        or isinstance(value["sequence"], bool)
        or value["sequence"] < 1
    ):
        raise ValueError("Invalid sync sequence")
    if (
        not isinstance(value["origin_sequence"], int)
        or isinstance(value["origin_sequence"], bool)
        or value["origin_sequence"] < 1
    ):
        raise ValueError("Invalid origin sequence")
    if not isinstance(value["deleted"], bool):
        raise ValueError("Invalid tombstone flag")
    if not isinstance(value["entity_key"], str) or len(value["entity_key"]) > 8192:
        raise ValueError("Invalid sync entity key")
    expected_prefix = {
        "photo": "photo:",
        "fingerprint": "fingerprint:",
        "unsupported": "unsupported:",
    }[value["entity_type"]]
    if not value["entity_key"].startswith(expected_prefix):
        raise ValueError("Sync key does not match entity type")
    if not value["deleted"] and not isinstance(value["payload"], dict):
        raise ValueError("Sync payload must be an object")
    return value


def _validated_relative_path(value: Any) -> str:
    if not isinstance(value, str) or not value or "\\" in value:
        raise ValueError("Invalid Library-relative sync path")
    path = PurePosixPath(value)
    if path.is_absolute() or any(part in {"", ".", ".."} for part in path.parts):
        raise ValueError("Invalid Library-relative sync path")
    return path.as_posix()


def _parse_datetime(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError as error:
        raise ValueError("Invalid date in sync payload") from error


def _photo_for_relative_path(db: Session, relative_path: str) -> Photo | None:
    root = get_settings().photo_root.resolve()
    source = db.scalar(select(Source).where(Source.root_path == str(root)))
    if source is None:
        return None
    return db.scalar(
        select(Photo).where(
            Photo.source_id == source.id,
            Photo.file_path == str(root / relative_path),
        )
    )


def _apply_photo(
    db: Session, change: dict[str, Any], sync_peer_id: str | None
) -> None:
    settings = get_settings()
    relative_path = _validated_relative_path(change["entity_key"][6:])
    photo = _photo_for_relative_path(db, relative_path)
    if change["deleted"]:
        if photo is None:
            return
        photo_id = photo.id
        affected_items = db.scalars(
            select(InboxItem.id).join(InboxMatch).where(InboxMatch.photo_id == photo_id)
        ).all()
        db.execute(delete(InboxMatch).where(InboxMatch.photo_id == photo_id))
        db.execute(delete(PhotoVisualBucket).where(PhotoVisualBucket.photo_id == photo_id))
        db.execute(
            delete(PhotoVisualRegionBucket).where(
                PhotoVisualRegionBucket.photo_id == photo_id
            )
        )
        db.execute(delete(PhotoFingerprint).where(PhotoFingerprint.photo_id == photo_id))
        db.delete(photo)
        for item_id in affected_items:
            item = db.get(InboxItem, item_id)
            if item is None:
                continue
            remaining_types = db.scalars(
                select(InboxMatch.match_type).where(
                    InboxMatch.inbox_item_id == item_id
                )
            ).all()
            item.status = (
                "exact_duplicate"
                if "exact" in remaining_types
                else "possible_match"
                if remaining_types
                else "unmatched"
            )
            scan = db.get(InboxScan, item.scan_id)
            if scan is not None:
                counts = dict(
                    db.execute(
                        select(InboxItem.status, func.count())
                        .where(InboxItem.scan_id == scan.id)
                        .group_by(InboxItem.status)
                    ).all()
                )
                scan.exact_matches = counts.get("exact_duplicate", 0)
                scan.possible_matches = counts.get("possible_match", 0)
                scan.unmatched = counts.get("unmatched", 0)
        for frame in range(4):
            preview = storyboard_preview_path(settings.preview_root, photo_id, frame)
            try:
                if stat.S_ISREG(preview.lstat().st_mode):
                    preview.unlink()
            except FileNotFoundError:
                pass
        return

    payload = change["payload"]
    if _validated_relative_path(payload.get("relative_path")) != relative_path:
        raise ValueError("Photo path does not match its sync key")
    root = settings.photo_root.resolve()
    source = db.scalar(select(Source).where(Source.root_path == str(root)))
    if source is None:
        source = Source(root_path=str(root), status="unknown")
        db.add(source)
        db.flush()
    if photo is None:
        photo = Photo(
            id=uuid4(),
            source_id=source.id,
            file_path=str(root / relative_path),
            file_name=str(payload.get("file_name") or PurePosixPath(relative_path).name),
            availability="available",
            processing_status="complete",
            sync_verification_pending=True,
            sync_verification_peer_id=sync_peer_id,
        )
        db.add(photo)
    try:
        photo.file_name = str(payload["file_name"])
        photo.file_size = int(payload["file_size"])
        photo.modified_at = _parse_datetime(payload.get("modified_at"))
        photo.is_video = bool(payload["is_video"])
        photo.video_duration_seconds = payload.get("video_duration_seconds")
        photo.video_codec = payload.get("video_codec")
        photo.video_frame_count = int(payload.get("video_frame_count") or 0)
        photo.captured_at = _parse_datetime(payload.get("captured_at"))
        photo.camera_make = payload.get("camera_make")
        photo.camera_model = payload.get("camera_model")
        photo.lens_model = payload.get("lens_model")
        photo.width = payload.get("width")
        photo.height = payload.get("height")
        photo.latitude = payload.get("latitude")
        photo.longitude = payload.get("longitude")
        photo.thumbnail_path = str(library_preview_path(settings.preview_root, photo.id))
        photo.sync_verification_pending = True
        if sync_peer_id is not None:
            photo.sync_verification_peer_id = sync_peer_id
        payload["photo_id"] = str(photo.id)
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f"Invalid photo payload for {relative_path}: {error}") from error


def _apply_fingerprint(db: Session, change: dict[str, Any]) -> None:
    from app.processing import (
        visual_full_frame_bands,
        visual_region_fingerprint_bands,
    )

    relative_path = _validated_relative_path(change["entity_key"][12:])
    photo = _photo_for_relative_path(db, relative_path)
    if photo is None:
        if change["deleted"]:
            return
        raise ValueError(f"Fingerprint arrived before its photo: {relative_path}")
    fingerprint = db.get(PhotoFingerprint, photo.id)
    db.execute(delete(PhotoVisualBucket).where(PhotoVisualBucket.photo_id == photo.id))
    db.execute(
        delete(PhotoVisualRegionBucket).where(
            PhotoVisualRegionBucket.photo_id == photo.id
        )
    )
    if change["deleted"]:
        if fingerprint is not None:
            db.delete(fingerprint)
        return

    payload = change["payload"]
    if _validated_relative_path(payload.get("relative_path")) != relative_path:
        raise ValueError("Fingerprint path does not match its sync key")
    if fingerprint is None:
        fingerprint = PhotoFingerprint(photo_id=photo.id, file_size=0, modified_ns=0, sha256="")
        db.add(fingerprint)
    try:
        fingerprint.file_size = int(payload["file_size"])
        fingerprint.modified_ns = int(payload["modified_ns"])
        fingerprint.sha256 = str(payload["sha256"])
        fingerprint.visual_hash = payload.get("visual_hash")
        fingerprint.visual_color_hash = payload.get("visual_color_hash")
        fingerprint.visual_region_hashes = payload.get("visual_region_hashes")
        fingerprint.storyboard_fingerprints = payload.get("storyboard_fingerprints")
        if fingerprint.visual_hash:
            regions = json.loads(fingerprint.visual_region_hashes or "[]")
            db.add_all(
                PhotoVisualBucket(photo_id=photo.id, band=band, value=value)
                for band, value in visual_full_frame_bands(fingerprint.visual_hash)
            )
            db.add_all(
                PhotoVisualRegionBucket(
                    photo_id=photo.id,
                    region_index=region_index,
                    band=band,
                    value=value,
                )
                for region_index, band, value in visual_region_fingerprint_bands(regions)
            )
    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
        raise ValueError(f"Invalid fingerprint payload for {relative_path}: {error}") from error


def _apply_unsupported(db: Session, change: dict[str, Any]) -> None:
    relative_path = _validated_relative_path(change["entity_key"][12:])
    existing = db.scalar(
        select(UnsupportedFile).where(
            UnsupportedFile.location == "library",
            UnsupportedFile.relative_path == relative_path,
        )
    )
    if change["deleted"]:
        if existing is not None:
            db.delete(existing)
        return
    payload = change["payload"]
    if _validated_relative_path(payload.get("relative_path")) != relative_path:
        raise ValueError("Unsupported-file path does not match its sync key")
    if existing is None:
        existing = UnsupportedFile(
            location="library",
            relative_path=relative_path,
            extension=payload.get("extension"),
            file_size=int(payload["file_size"]),
            modified_ns=int(payload["modified_ns"]),
            last_seen_scan_id=uuid4(),
        )
        db.add(existing)
    else:
        existing.extension = payload.get("extension")
        existing.file_size = int(payload["file_size"])
        existing.modified_ns = int(payload["modified_ns"])
        existing.last_seen_scan_id = uuid4()


def apply_domain_change(
    db: Session, change: dict[str, Any], sync_peer_id: str | None = None
) -> None:
    change = change_from_dict(change)
    if change["entity_type"] == "photo":
        _apply_photo(db, change, sync_peer_id)
    elif change["entity_type"] == "fingerprint":
        _apply_fingerprint(db, change)
    else:
        _apply_unsupported(db, change)


def merge_version_vectors(*vectors: dict[str, int]) -> dict[str, int]:
    merged: dict[str, int] = {}
    for vector in vectors:
        for node_id, counter in vector.items():
            merged[node_id] = max(merged.get(node_id, 0), int(counter))
    return merged


def append_imported_change(db: Session, change: dict[str, Any]) -> None:
    record_change(
        db,
        entity_type=change["entity_type"],
        entity_key=change["entity_key"],
        payload=change["payload"],
        deleted=change["deleted"],
        version=change["version"],
        origin_node_id=UUID(change["origin_node_id"]),
        origin_sequence=change["origin_sequence"],
    )


def append_resolved_change(
    db: Session,
    selected: dict[str, Any],
    local: dict[str, Any] | None,
    remote: dict[str, Any],
) -> None:
    node = _node(db)
    version = merge_version_vectors(
        local["version"] if local else {},
        remote["version"],
    )
    version[str(node.node_id)] = int(version.get(str(node.node_id), 0)) + 1
    record_change(
        db,
        entity_type=selected["entity_type"],
        entity_key=selected["entity_key"],
        payload=selected.get("payload"),
        deleted=bool(selected.get("deleted")),
        version=version,
    )


install_sync_tracking()
