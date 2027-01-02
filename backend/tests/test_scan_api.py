from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app import main, tasks
from app.db import Base
from app.models import (
    InboxItem,
    InboxMatch,
    InboxScan,
    Photo,
    PhotoFingerprint,
    PhotoJob,
    PhotoVisualBucket,
    PhotoVisualRegionBucket,
    Scan,
    ScanExternalPath,
    ScanItem,
    ScanPhotoContribution,
    ScanSourceCount,
    Source,
    SyncChange,
)
from app.previews import library_preview_path, storyboard_preview_path


@pytest.fixture
def test_client(monkeypatch: pytest.MonkeyPatch):
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    test_session = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, "SessionLocal", test_session)
    monkeypatch.setattr(main, "init_db", lambda: None)
    with TestClient(main.app) as client:
        yield client, test_session
    engine.dispose()


@pytest.fixture
def queue_services(monkeypatch: pytest.MonkeyPatch):
    class FakeRedis:
        def __init__(self) -> None:
            self.values = {"workers:paused": "1"}
            self.hashes = {}

        def get(self, key):
            return self.values.get(key)

        def set(self, key, value, ex=None, nx=False):
            if nx and key in self.values:
                return False
            self.values[key] = value
            return True

        def delete(self, key):
            self.values.pop(key, None)

        def scan_iter(self, pattern):
            prefix = pattern.rstrip("*")
            return sorted({
                key
                for key in (*self.values, *self.hashes)
                if key.startswith(prefix)
            })

        def hget(self, key, field):
            return self.hashes.get(key, {}).get(field, self.values.get(key))

        def hgetall(self, key):
            return self.hashes.get(key, {})

        def hset(self, key, field=None, value=None, mapping=None):
            updates = mapping or {field: value}
            self.hashes.setdefault(key, {}).update(
                {name: str(item) for name, item in updates.items()}
            )

        def eval(self, _script, _key_count, key, token):
            if self.values.get(key) == token:
                self.values.pop(key, None)

    class FakeBoundQueue:
        def __init__(self, purge_count: int) -> None:
            self.purge_count = purge_count

        def purge(self):
            return self.purge_count

    class FakeQueue:
        def __init__(self, purge_count: int) -> None:
            self.purge_count = purge_count

        def bind(self, _channel):
            return FakeBoundQueue(self.purge_count)

    class FakeConnection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def channel(self):
            return object()

    fake_redis = FakeRedis()
    monkeypatch.setattr(main, "control_redis", fake_redis)
    monkeypatch.setattr(main, "_broker_queue_depth", lambda _queue: 7)
    monkeypatch.setattr(
        main,
        "celery_app",
        SimpleNamespace(
            connection_for_write=lambda: FakeConnection(),
            amqp=SimpleNamespace(
                queues={
                    "traversal": FakeQueue(2),
                    "celery": FakeQueue(3),
                    "matching": FakeQueue(4),
                    "video": FakeQueue(5),
                }
            ),
        ),
    )
    return fake_redis


def test_confirm_empty_scan_does_not_change_catalog(test_client) -> None:
    client, test_session = test_client
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="confirm_empty")
        db.add(scan)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path="/photos/removed.jpg",
            file_name="removed.jpg",
            availability="available",
            last_seen_scan_id=uuid4(),
        )
        db.add(photo)
        db.commit()
        scan_id = scan.id
        photo_id = photo.id

    response = client.post(f"/api/scans/{scan_id}/confirm-empty")

    assert response.status_code == 409
    assert "source may be unavailable" in response.json()["detail"]
    with test_session() as db:
        photo = db.get(Photo, photo_id)
        assert photo.availability == "available"
        assert photo.last_seen_scan_id != scan_id


def test_queue_inventory_reports_pause_and_pending_queue_depths(
    test_client, queue_services
) -> None:
    client, _ = test_client

    response = client.get("/api/queues")

    assert response.status_code == 200, response.json()
    result = response.json()
    assert result["paused"] is True
    assert result["active_or_reserved_tasks"] == 0
    assert result["clear_ready"] is True
    assert [queue["queue"] for queue in result["queues"]] == [
        "traversal",
        "processing",
        "matching",
        "video",
    ]
    assert [queue["pending"] for queue in result["queues"]] == [7, 7, 7, 7]
    assert [queue["configured_capacity"] for queue in result["queues"]] == [1, 2, 1, 1]
    assert [queue["maximum_capacity"] for queue in result["queues"]] == [1, 7, 6, 6]


def _register_capacity_workers(queue_services) -> None:
    roles = {
        "traversal": ("traversal", 1),
        "processing": ("processing", 2),
        "matching": ("matching", 1),
        "video": ("video", 1),
    }
    heartbeat_at = datetime.now(timezone.utc).isoformat()
    for role, (queue_role, capacity) in roles.items():
        queue_services.hset(
            f"workers:heartbeat:{role}@worker",
            mapping={
                "role": queue_role,
                "heartbeat_at": heartbeat_at,
                "current_capacity": capacity,
                "configured_capacity": capacity,
                "capacity_error": "",
            },
        )


def test_queue_capacity_can_change_independently_and_persists(
    test_client, queue_services
) -> None:
    client, _ = test_client
    _register_capacity_workers(queue_services)

    response = client.put(
        "/api/queues/capacity",
        json={"queue": "video", "capacity": 2},
    )

    assert response.status_code == 200
    capacities = {
        queue["queue"]: queue["configured_capacity"]
        for queue in response.json()["queues"]
    }
    assert capacities == {
        "traversal": 1,
        "processing": 2,
        "matching": 1,
        "video": 2,
    }
    assert queue_services.hget("workers:capacities", "video") == "2"
    assert client.get("/api/queues").json()["queues"][3]["configured_capacity"] == 2


def test_queue_capacity_shrink_waits_for_current_workers_to_drain(
    test_client, queue_services
) -> None:
    client, _ = test_client
    _register_capacity_workers(queue_services)

    response = client.put(
        "/api/queues/capacity",
        json={"queue": "processing", "capacity": 1},
    )
    processing = next(
        queue for queue in response.json()["queues"]
        if queue["queue"] == "processing"
    )

    assert response.status_code == 200
    assert processing["configured_capacity"] == 1
    assert processing["current_capacity"] == 2
    assert processing["capacity_status"] == "draining"


def test_queue_capacity_enforces_combined_limit(
    test_client, queue_services
) -> None:
    client, _ = test_client
    _register_capacity_workers(queue_services)

    processing_response = client.put(
        "/api/queues/capacity",
        json={"queue": "processing", "capacity": 7},
    )
    matching_response = client.put(
        "/api/queues/capacity",
        json={"queue": "matching", "capacity": 2},
    )

    assert processing_response.status_code == 200
    assert matching_response.status_code == 409
    assert "combined limit is 10" in matching_response.json()["detail"]
    matching = next(
        queue for queue in processing_response.json()["queues"]
        if queue["queue"] == "matching"
    )
    assert matching["maximum_capacity"] == 1
    assert queue_services.hget("workers:capacities", "processing") == "7"
    assert queue_services.hget("workers:capacities", "matching") is None


def test_queue_capacity_does_not_overcommit_while_another_queue_drains(
    test_client, queue_services
) -> None:
    client, _ = test_client
    _register_capacity_workers(queue_services)

    shrink = client.put(
        "/api/queues/capacity",
        json={"queue": "processing", "capacity": 1},
    )
    increase = client.put(
        "/api/queues/capacity",
        json={"queue": "matching", "capacity": 7},
    )

    assert shrink.status_code == 200
    assert increase.status_code == 409
    assert "while existing pools drain" in increase.json()["detail"]
    assert queue_services.hget("workers:capacities", "processing") == "1"
    assert queue_services.hget("workers:capacities", "matching") is None


def test_queue_capacity_requires_a_live_worker_and_valid_queue_bounds(
    test_client, queue_services
) -> None:
    client, _ = test_client

    unavailable = client.put(
        "/api/queues/capacity",
        json={"queue": "video", "capacity": 2},
    )
    too_large = client.put(
        "/api/queues/capacity",
        json={"queue": "video", "capacity": 8},
    )
    traversal = client.put(
        "/api/queues/capacity",
        json={"queue": "traversal", "capacity": 2},
    )

    assert unavailable.status_code == 503
    assert "No live video worker" in unavailable.json()["detail"]
    assert too_large.status_code == 422
    assert traversal.status_code == 422
    assert queue_services.hget("workers:capacities", "video") is None


def test_worker_capacity_reconciliation_uses_celery_autoscaler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeRedis:
        def __init__(self) -> None:
            self.values = {"workers:capacities:processing": "4"}

        def hget(self, key, field):
            return self.values.get(f"{key}:{field}")

    class FakeAutoscaler:
        max_concurrency = 1
        min_concurrency = 1

        def __init__(self) -> None:
            self.updates = []

        def update(self, max, min):
            self.updates.append((max, min))
            self.max_concurrency = max
            self.min_concurrency = min

    autoscaler = FakeAutoscaler()
    sender = SimpleNamespace(
        autoscaler=autoscaler,
        pool=SimpleNamespace(num_processes=4),
    )
    monkeypatch.setattr(tasks, "control_redis", FakeRedis())

    current, configured = tasks._sync_worker_capacity(sender, tasks.WORKER_QUEUE)

    assert (current, configured) == (4, 4)
    assert autoscaler.updates == [(4, 4)]


@pytest.mark.parametrize(
    ("paused", "active_key", "expected_detail"),
    [
        (False, None, "Pause workers"),
        (True, "workers:reserved:worker-a:task-1", "active or reserved"),
        (True, "workers:active:worker-a:task-1", "active or reserved"),
    ],
)
def test_queue_clear_requires_paused_and_drained_workers(
    test_client, queue_services, paused, active_key, expected_detail
) -> None:
    client, _ = test_client
    queue_services.values["workers:paused"] = "1" if paused else "0"
    if active_key:
        queue_services.values[f"{active_key}:task_id"] = "task-1"

    response = client.post("/api/queues/clear", json={"queue": "processing"})

    assert response.status_code == 409
    assert expected_detail in response.json()["detail"]


def test_clear_processing_queue_fails_pending_items_and_photo_jobs(
    test_client, queue_services, monkeypatch
) -> None:
    client, test_session = test_client
    monkeypatch.setattr(tasks, "SessionLocal", test_session)
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(
            source_id=source.id,
            status="scanning",
            traversal_complete=True,
            items_total=1,
            jobs_total=1,
        )
        db.add(scan)
        db.flush()
        item = ScanItem(
            scan_type="library",
            scan_id=scan.id,
            item_kind="file",
            relative_path="pending.jpg",
            file_path="/photos/pending.jpg",
            status="queued",
        )
        photo = Photo(
            source_id=source.id,
            file_path="/photos/photo.jpg",
            file_name="photo.jpg",
            processing_status="queued",
        )
        db.add_all([item, photo])
        db.flush()
        job = PhotoJob(scan_id=scan.id, photo_id=photo.id, status="queued")
        db.add(job)
        db.commit()
        scan_id = scan.id
        item_id = item.id
        photo_id = photo.id
        job_id = job.id

    response = client.post("/api/queues/clear", json={"queue": "processing"})

    assert response.status_code == 200
    assert response.json() == {
        "queue": "processing",
        "purged_messages": 3,
        "interrupted_scans": 1,
        "failed_items": 1,
        "failed_photo_jobs": 1,
    }
    with test_session() as db:
        assert db.get(ScanItem, item_id).status == "failed"
        assert db.get(PhotoJob, job_id).status == "failed"
        photo = db.get(Photo, photo_id)
        assert photo.processing_status == "failed"
        assert "cleared" in photo.processing_error
        assert db.get(Scan, scan_id).status == "failed"


def test_clear_traversal_queue_preserves_recovery_and_fails_descendants(
    test_client, queue_services, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    monkeypatch.setattr(tasks, "SessionLocal", test_session)
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="queued", scope_path="folder")
        db.add(scan)
        db.flush()
        original_path = tmp_path / "folder" / "pending.jpg"
        original_path.parent.mkdir()
        original_path.write_bytes(b"keep original bytes")
        item = ScanItem(
            scan_type="library",
            scan_id=scan.id,
            item_kind="file",
            relative_path="folder/pending.jpg",
            file_path=str(original_path),
            status="queued",
        )
        completed_item = ScanItem(
            scan_type="library",
            scan_id=scan.id,
            item_kind="file",
            relative_path="folder/completed.jpg",
            file_path="/photos/folder/completed.jpg",
            status="complete",
        )
        photo = Photo(
            source_id=source.id,
            file_path="/photos/folder/processed.jpg",
            file_name="processed.jpg",
            processing_status="queued",
        )
        completed_photo = Photo(
            source_id=source.id,
            file_path="/photos/folder/completed.jpg",
            file_name="completed.jpg",
            processing_status="complete",
        )
        db.add_all([item, completed_item, photo, completed_photo])
        db.flush()
        db.add_all(
            [
                ScanSourceCount(
                    scan_id=scan.id,
                    folder_path="",
                    counts="{}",
                    counts_known=True,
                ),
                ScanPhotoContribution(
                    scan_id=scan.id,
                    photo_id=photo.id,
                    relative_path="folder/processed.jpg",
                    counts="{}",
                ),
                ScanExternalPath(
                    scan_id=scan.id,
                    relative_path="folder/external",
                ),
            ]
        )
        job = PhotoJob(scan_id=scan.id, photo_id=photo.id, status="queued")
        completed_job = PhotoJob(
            scan_id=scan.id, photo_id=completed_photo.id, status="complete"
        )
        db.add_all([job, completed_job])
        db.commit()
        scan_id = scan.id
        item_id = item.id
        completed_item_id = completed_item.id
        photo_id = photo.id
        job_id = job.id
        completed_job_id = completed_job.id
    marker = main._queued_library_scan_key(scan_id)
    queue_services.values[marker] = "123"

    response = client.post("/api/queues/clear", json={"queue": "traversal"})

    assert response.status_code == 200
    assert response.json()["interrupted_scans"] == 1
    assert response.json()["failed_items"] == 1
    assert response.json()["failed_photo_jobs"] == 1
    assert marker not in queue_services.values
    with test_session() as db:
        scan = db.get(Scan, scan_id)
        assert scan.status == "failed"
        assert "interrupted" in scan.error
        assert db.get(ScanItem, item_id).status == "failed"
        assert db.get(ScanItem, completed_item_id).status == "complete"
        assert db.get(PhotoJob, job_id).status == "failed"
        assert db.get(PhotoJob, completed_job_id).status == "complete"
        assert db.get(Photo, photo_id).processing_status == "failed"
        assert db.query(ScanSourceCount).filter_by(scan_id=scan_id).count() == 0
        assert (
            db.query(ScanPhotoContribution).filter_by(scan_id=scan_id).count()
            == 0
        )
        assert db.query(ScanExternalPath).filter_by(scan_id=scan_id).count() == 0
    assert original_path.read_bytes() == b"keep original bytes"
    assert client.get("/api/scans").json()[0]["recovery_available"] is True

    monkeypatch.setattr(
        main.scan_library,
        "apply_async",
        lambda args, task_id: None,
    )
    recovery = client.post(f"/api/scans/{scan_id}/recover")

    assert recovery.status_code == 202
    assert recovery.json()["scope_path"] == "folder"
    with test_session() as db:
        assert db.get(Scan, scan_id).status == "failed"


def test_cleared_inbox_traversal_can_be_recovered(
    test_client, queue_services, monkeypatch
) -> None:
    client, test_session = test_client
    monkeypatch.setattr(tasks, "SessionLocal", test_session)
    with test_session() as db:
        scan = InboxScan(status="queued")
        db.add(scan)
        db.flush()
        inbox_item = InboxItem(
            scan_id=scan.id,
            relative_path="pending.jpg",
            file_name="pending.jpg",
            status="processing",
        )
        scan_item = ScanItem(
            scan_type="inbox",
            scan_id=scan.id,
            item_kind="file",
            relative_path="pending.jpg",
            file_path="/inbox/pending.jpg",
            status="queued",
        )
        db.add_all([inbox_item, scan_item])
        db.commit()
        scan_id = scan.id
        item_id = inbox_item.id

    response = client.post("/api/queues/clear", json={"queue": "traversal"})

    assert response.status_code == 200
    with test_session() as db:
        assert db.get(InboxItem, item_id).status == "interrupted"
        assert db.get(InboxScan, scan_id).status == "failed"
        assert main._inbox_scan_result(db, db.get(InboxScan, scan_id)).recovery_available

    enqueued = []
    monkeypatch.setattr(
        main.scan_inbox,
        "apply_async",
        lambda args: enqueued.append(args),
    )
    recovery = client.post(f"/api/inbox/scans/{scan_id}/recover")

    assert recovery.status_code == 202
    assert recovery.json()["id"] != str(scan_id)
    assert enqueued == [[recovery.json()["id"]]]
    with test_session() as db:
        assert db.get(InboxScan, scan_id).status == "failed"


def test_clear_matching_queue_returns_inbox_item_to_unmatched(
    test_client, queue_services, monkeypatch
) -> None:
    client, test_session = test_client
    monkeypatch.setattr(tasks, "SessionLocal", test_session)
    with test_session() as db:
        scan = InboxScan(
            status="scanning",
            traversal_complete=True,
            items_total=1,
        )
        db.add(scan)
        db.flush()
        inbox_item = InboxItem(
            scan_id=scan.id,
            relative_path="copy.jpg",
            file_name="copy.jpg",
            status="matching",
        )
        db.add(inbox_item)
        db.flush()
        scan_item = ScanItem(
            scan_type="inbox",
            scan_id=scan.id,
            item_kind="match",
            relative_path="copy.jpg",
            file_path="/inbox/copy.jpg",
            status="queued",
        )
        db.add(scan_item)
        db.commit()
        item_id = inbox_item.id

    response = client.post("/api/queues/clear", json={"queue": "matching"})

    assert response.status_code == 200
    assert response.json()["failed_items"] == 1
    with test_session() as db:
        inbox_item = db.get(InboxItem, item_id)
        assert inbox_item.status == "unmatched"
        assert "matching" in inbox_item.error


def test_clear_video_queue_interrupts_analysis_and_fails_video_job(
    test_client, queue_services, monkeypatch
) -> None:
    client, test_session = test_client
    monkeypatch.setattr(tasks, "SessionLocal", test_session)
    with test_session() as db:
        scan = InboxScan(
            status="scanning",
            traversal_complete=True,
            items_total=1,
        )
        db.add(scan)
        db.flush()
        inbox_item = InboxItem(
            scan_id=scan.id,
            relative_path="clip.mp4",
            file_name="clip.mp4",
            status="processing",
            is_video=True,
        )
        source = Source(root_path="/photos")
        db.add_all([inbox_item, source])
        db.flush()
        library_scan = Scan(source_id=source.id, status="scanning")
        db.add(library_scan)
        db.flush()
        item = ScanItem(
            scan_type="inbox",
            scan_id=scan.id,
            item_kind="file",
            relative_path="clip.mp4",
            file_path="/inbox/clip.mp4",
            status="queued",
        )
        photo = Photo(
            source_id=source.id,
            file_path="/photos/clip.mp4",
            file_name="clip.mp4",
            is_video=True,
            processing_status="queued",
        )
        db.add_all([item, photo])
        db.flush()
        job = PhotoJob(scan_id=library_scan.id, photo_id=photo.id, status="queued")
        db.add(job)
        db.commit()
        inbox_item_id = inbox_item.id
        job_id = job.id
        photo_id = photo.id

    response = client.post("/api/queues/clear", json={"queue": "video"})

    assert response.status_code == 200
    assert response.json()["failed_items"] == 1
    assert response.json()["failed_photo_jobs"] == 1
    with test_session() as db:
        assert db.get(InboxItem, inbox_item_id).status == "interrupted"
        assert db.get(PhotoJob, job_id).status == "failed"
        assert db.get(Photo, photo_id).processing_status == "failed"


def test_api_startup_migrates_flat_library_preview_and_keeps_thumbnail_url(
    test_client, monkeypatch, tmp_path
) -> None:
    _, test_session = test_client
    preview_root = tmp_path / "previews"
    preview_root.mkdir()
    monkeypatch.setattr(main.settings, "preview_root", preview_root)
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path="/photos/photo.jpg",
            file_name="photo.jpg",
        )
        db.add(photo)
        db.flush()
        photo.thumbnail_path = str(preview_root / f"{photo.id}.jpg")
        db.commit()
        photo_id = photo.id

    legacy_path = preview_root / f"{photo_id}.jpg"
    legacy_path.write_bytes(b"cached jpeg")
    with TestClient(main.app) as restarted_client:
        assert not legacy_path.exists()
        assert library_preview_path(preview_root, photo_id).read_bytes() == b"cached jpeg"
        with test_session() as db:
            assert db.get(Photo, photo_id).thumbnail_path == str(
                library_preview_path(preview_root, photo_id)
            )
        response = restarted_client.get(f"/api/photos/{photo_id}/thumbnail")

    assert response.status_code == 200
    assert response.content == b"cached jpeg"


def test_get_photo_returns_latest_catalog_state(test_client) -> None:
    client, test_session = test_client
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path="/photos/photo.jpg",
            file_name="photo.jpg",
            processing_status="complete",
            camera_make="Example Camera",
        )
        db.add(photo)
        db.commit()
        photo_id = photo.id

    response = client.get(f"/api/photos/{photo_id}")

    assert response.status_code == 200
    assert response.json()["id"] == str(photo_id)
    assert response.json()["camera_make"] == "Example Camera"
    assert response.json()["processing_status"] == "complete"


def test_remove_photo_from_library_cleans_catalog_but_preserves_original(
    test_client, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    preview_root = tmp_path / "previews"
    photo_root.mkdir()
    preview_root.mkdir()
    original = photo_root / "photo.jpg"
    original.write_bytes(b"original image bytes")
    monkeypatch.setattr(main.settings, "photo_root", photo_root)
    monkeypatch.setattr(main.settings, "preview_root", preview_root)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        inbox_scan = InboxScan(
            status="completed",
            total_items=1,
            exact_matches=1,
        )
        scan = Scan(source_id=source.id, status="completed")
        db.add_all([source, inbox_scan])
        db.flush()
        scan.source_id = source.id
        db.add(scan)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            availability="available",
            processing_status="complete",
        )
        inbox_item = InboxItem(
            scan_id=inbox_scan.id,
            relative_path="incoming.jpg",
            file_name="incoming.jpg",
            status="exact_duplicate",
        )
        db.add_all([photo, inbox_item])
        db.flush()
        fingerprint = PhotoFingerprint(
            photo_id=photo.id,
            file_size=19,
            modified_ns=1,
            sha256="a" * 64,
            visual_hash="b" * 16,
            visual_region_hashes="[]",
        )
        db.add(fingerprint)
        db.flush()
        db.add_all(
            [
                PhotoJob(
                    scan_id=scan.id,
                    photo_id=photo.id,
                    status="failed",
                ),
                PhotoVisualBucket(photo_id=photo.id, band=0, value=1),
                PhotoVisualRegionBucket(
                    photo_id=photo.id,
                    region_index=0,
                    band=0,
                    value=1,
                ),
                InboxMatch(
                    inbox_item_id=inbox_item.id,
                    photo_id=photo.id,
                    match_type="exact",
                ),
                ScanItem(
                    scan_type="library",
                    scan_id=scan.id,
                    item_kind="file",
                    relative_path=original.name,
                    file_path=str(original),
                    photo_id=photo.id,
                    status="complete",
                ),
            ]
        )
        db.commit()
        photo_id = photo.id
        inbox_item_id = inbox_item.id

    thumbnail = library_preview_path(preview_root, photo_id)
    thumbnail.parent.mkdir(parents=True)
    thumbnail.write_bytes(b"thumbnail")
    invalidations = []
    monkeypatch.setattr(
        main,
        "mark_source_inventory_stale",
        lambda redis, paths=None: invalidations.append((redis, paths)),
    )

    response = client.delete(f"/api/photos/{photo_id}")

    assert response.status_code == 200
    assert response.json()["photo_id"] == str(photo_id)
    assert "original file was not changed" in response.json()["message"]
    assert original.read_bytes() == b"original image bytes"
    assert not thumbnail.exists()
    assert client.get(f"/api/photos/{photo_id}").status_code == 404
    assert invalidations == [(main.control_redis, ["photo.jpg"])]
    with test_session() as db:
        assert db.get(Photo, photo_id) is None
        assert db.get(PhotoFingerprint, photo_id) is None
        assert db.scalar(
            select(PhotoJob.id).where(PhotoJob.photo_id == photo_id)
        ) is None
        assert db.scalar(
            select(PhotoVisualBucket.photo_id).where(
                PhotoVisualBucket.photo_id == photo_id
            )
        ) is None
        assert db.scalar(
            select(PhotoVisualRegionBucket.photo_id).where(
                PhotoVisualRegionBucket.photo_id == photo_id
            )
        ) is None
        inbox_item = db.get(InboxItem, inbox_item_id)
        assert inbox_item.status == "unmatched"
        assert db.scalar(
            select(InboxMatch.inbox_item_id).where(
                InboxMatch.inbox_item_id == inbox_item_id
            )
        ) is None
        assert db.get(InboxScan, inbox_item.scan_id).exact_matches == 0
        assert db.get(InboxScan, inbox_item.scan_id).unmatched == 1
        scan_item = db.scalar(
            select(ScanItem).where(
                ScanItem.scan_type == "library",
                ScanItem.photo_id.is_(None),
            )
        )
        assert scan_item is not None
        assert scan_item.status == "complete"
        sync_changes = db.scalars(
            select(SyncChange)
            .where(
                SyncChange.entity_key.in_(
                    {"photo:photo.jpg", "fingerprint:photo.jpg"}
                )
            )
            .order_by(SyncChange.sequence)
        ).all()
        assert [(change.entity_key, change.deleted) for change in sync_changes[-2:]] == [
            ("fingerprint:photo.jpg", True),
            ("photo:photo.jpg", True),
        ]


def test_remove_missing_video_clears_storyboards(test_client, monkeypatch, tmp_path) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    preview_root = tmp_path / "previews"
    photo_root.mkdir()
    preview_root.mkdir()
    monkeypatch.setattr(main.settings, "photo_root", photo_root)
    monkeypatch.setattr(main.settings, "preview_root", preview_root)
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "missing.mov"),
            file_name="missing.mov",
            availability="missing",
            processing_status="complete",
            is_video=True,
            video_frame_count=3,
        )
        db.add(photo)
        db.commit()
        photo_id = photo.id

    storyboard_paths = [
        storyboard_preview_path(preview_root, photo_id, frame_index)
        for frame_index in range(3)
    ]
    for path in storyboard_paths:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"cached frame")
    monkeypatch.setattr(main, "mark_source_inventory_stale", lambda *_args: None)

    response = client.delete(f"/api/photos/{photo_id}")

    assert response.status_code == 200
    assert all(not path.exists() for path in storyboard_paths)
    with test_session() as db:
        assert db.get(Photo, photo_id) is None


def test_remove_photo_rejects_queued_work_or_overlapping_scan_but_allows_inbox_work(
    test_client, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    original = photo_root / "folder" / "photo.jpg"
    original.parent.mkdir()
    original.write_bytes(b"original")
    monkeypatch.setattr(main.settings, "photo_root", photo_root)
    monkeypatch.setattr(main.settings, "preview_root", tmp_path / "previews")
    monkeypatch.setattr(main, "mark_source_inventory_stale", lambda *_args: None)
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
        )
        scan = Scan(source_id=source.id, status="completed")
        db.add_all([photo, scan])
        db.flush()
        job = PhotoJob(scan_id=scan.id, photo_id=photo.id, status="queued")
        db.add(job)
        db.commit()
        photo_id = photo.id

    queued_response = client.delete(f"/api/photos/{photo_id}")
    assert queued_response.status_code == 409
    assert "processing work" in queued_response.json()["detail"]

    with test_session() as db:
        db.query(PhotoJob).filter(PhotoJob.photo_id == photo_id).delete()
        source_id = db.scalar(select(Photo.source_id).where(Photo.id == photo_id))
        completed_scan = db.scalar(
            select(Scan).where(Scan.source_id == source_id)
        )
        item = ScanItem(
            scan_type="library",
            scan_id=completed_scan.id,
            item_kind="file",
            relative_path="folder/photo.jpg",
            file_path=str(original),
            status="queued",
        )
        db.add(item)
        db.commit()
        item_id = item.id

    item_response = client.delete(f"/api/photos/{photo_id}")
    assert item_response.status_code == 409
    assert "queued or active Library item work" in item_response.json()["detail"]

    with test_session() as db:
        db.get(ScanItem, item_id).status = "complete"
        db.add(
            Scan(
                source_id=db.scalar(select(Photo.source_id).where(Photo.id == photo_id)),
                status="scanning",
                scope_path="folder",
            )
        )
        db.commit()

    scan_response = client.delete(f"/api/photos/{photo_id}")
    assert scan_response.status_code == 409
    assert "active Library scan" in scan_response.json()["detail"]

    with test_session() as db:
        db.query(Scan).filter(Scan.status == "scanning").update(
            {Scan.status: "completed"}
        )
        inbox_scan = InboxScan(status="scanning", items_total=1)
        db.add(inbox_scan)
        db.flush()
        db.add_all(
            [
                InboxItem(
                    scan_id=inbox_scan.id,
                    relative_path="incoming.jpg",
                    file_name="incoming.jpg",
                    status="matching",
                ),
                ScanItem(
                    scan_type="inbox",
                    scan_id=inbox_scan.id,
                    item_kind="match",
                    relative_path="incoming.jpg",
                    file_path=str(tmp_path / "inbox" / "incoming.jpg"),
                    status="processing",
                ),
                ScanItem(
                    scan_type="inbox",
                    scan_id=inbox_scan.id,
                    item_kind="file",
                    relative_path="still-processing.jpg",
                    file_path=str(tmp_path / "inbox" / "still-processing.jpg"),
                    status="processing",
                ),
            ]
        )
        db.commit()

    inbox_response = client.delete(f"/api/photos/{photo_id}")
    assert inbox_response.status_code == 200
    with test_session() as db:
        assert db.get(Photo, photo_id) is None



def test_removed_photo_is_recreated_as_new_on_library_scan(
    test_client, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    preview_root = tmp_path / "previews"
    photo_root.mkdir()
    preview_root.mkdir()
    original = photo_root / "photo.jpg"
    original.write_bytes(b"unchanged original")
    monkeypatch.setattr(main.settings, "photo_root", photo_root)
    monkeypatch.setattr(main.settings, "preview_root", preview_root)
    monkeypatch.setattr(main, "mark_source_inventory_stale", lambda *_args: None)
    monkeypatch.setattr(tasks, "SessionLocal", test_session)
    monkeypatch.setattr(tasks, "_workers_are_paused", lambda: False)
    monkeypatch.setattr(tasks, "_set_active_task_stage", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(tasks, "_update_active_task", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(tasks, "mark_source_inventory_stale", lambda *_args: None)
    monkeypatch.setattr(tasks, "enqueue_photo_job", lambda *_args: None)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        old_photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            availability="available",
            processing_status="complete",
        )
        db.add(old_photo)
        db.commit()
        old_photo_id = old_photo.id

    removed = client.delete(f"/api/photos/{old_photo_id}")
    assert removed.status_code == 200

    with test_session() as db:
        source = db.scalar(select(Source).where(Source.root_path == str(photo_root)))
        scan = Scan(source_id=source.id, status="scanning")
        db.add(scan)
        db.flush()
        item = ScanItem(
            scan_type="library",
            scan_id=scan.id,
            item_kind="file",
            relative_path=original.name,
            file_path=str(original),
            status="queued",
        )
        db.add(item)
        db.commit()
        scan_id = scan.id
        item_id = item.id

    tasks.process_library_item.run(str(item_id), str(scan_id))

    assert original.read_bytes() == b"unchanged original"
    with test_session() as db:
        recreated = db.scalar(
            select(Photo).where(
                Photo.source_id
                == db.scalar(select(Source.id).where(Source.root_path == str(photo_root))),
                Photo.file_path == str(original),
            )
        )
        assert recreated is not None
        assert recreated.id != old_photo_id
        assert recreated.processing_status == "queued"
        assert db.scalar(
            select(PhotoJob.id).where(
                PhotoJob.photo_id == recreated.id,
                PhotoJob.status == "queued",
            )
        ) is not None


def test_stale_library_scan_is_reported_and_can_be_recovered(
    test_client, monkeypatch
) -> None:
    client, test_session = test_client

    class FakeRedis:
        values = {}

        def get(self, key):
            return self.values.get(key)

        def set(self, key, value, ex=None):
            self.values[key] = value
            return True

        def delete(self, key):
            self.values.pop(key, None)

        def scan_iter(self, _pattern):
            return []

        def hgetall(self, _key):
            return {}

    fake_redis = FakeRedis()
    monkeypatch.setattr(main, "control_redis", fake_redis)
    enqueued = []
    monkeypatch.setattr(
        main.scan_library,
        "apply_async",
        lambda args, task_id: enqueued.append((args, task_id)),
    )
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        stale_scan = Scan(
            source_id=source.id,
            status="queued",
            jobs_total=7146,
            jobs_finished=6921,
            created_at=datetime.now(timezone.utc) - timedelta(hours=3),
        )
        db.add(stale_scan)
        db.flush()
        db.add(
            ScanSourceCount(
                scan_id=stale_scan.id,
                folder_path="",
                counts="{}",
                counts_known=True,
            )
        )
        db.commit()
        stale_scan_id = stale_scan.id

    scan_list = client.get("/api/scans")
    assert scan_list.status_code == 200
    reported_scan = scan_list.json()[0]
    assert reported_scan["task_state"] == "not_reported"
    assert reported_scan["recovery_available"] is True
    assert reported_scan["jobs_finished"] == 6921
    assert reported_scan["jobs_total"] == 7146

    response = client.post(f"/api/scans/{stale_scan_id}/recover")

    assert response.status_code == 202
    replacement = response.json()
    assert replacement["status"] == "queued"
    assert replacement["task_state"] == "queued"
    assert "started a replacement scan" in replacement["message"]
    assert len(enqueued) == 1
    assert enqueued[0][1] == replacement["id"]
    with test_session() as db:
        interrupted = db.get(Scan, stale_scan_id)
        assert interrupted.status == "failed"
        assert "marked interrupted" in interrupted.error
        assert db.query(ScanSourceCount).filter_by(scan_id=stale_scan_id).count() == 0


def test_recent_inbox_scans_are_returned_newest_first_and_bounded(test_client) -> None:
    client, test_session = test_client
    with test_session() as db:
        scans = [
            InboxScan(
                status="completed",
                total_items=index,
                exact_matches=index,
                created_at=datetime(2026, 1, 1, tzinfo=timezone.utc)
                + timedelta(minutes=index),
            )
            for index in range(21)
        ]
        db.add_all(scans)
        db.commit()
        scan_ids = [str(scan.id) for scan in reversed(scans)]

    response = client.get("/api/inbox/scans")

    assert response.status_code == 200
    results = response.json()
    assert len(results) == 20
    assert [scan["id"] for scan in results] == scan_ids[:20]
    assert results[0]["total_items"] == 20
    assert results[0]["exact_matches"] == 20


def test_scan_with_old_queue_marker_can_be_recovered(test_client, monkeypatch) -> None:
    client, test_session = test_client

    class FakeRedis:
        def __init__(self):
            self.values = {}

        def get(self, key):
            return self.values.get(key)

        def set(self, key, value, ex=None):
            self.values[key] = value
            return True

        def delete(self, key):
            self.values.pop(key, None)

        def scan_iter(self, _pattern):
            return []

        def hgetall(self, _key):
            return {}

    fake_redis = FakeRedis()
    monkeypatch.setattr(main, "control_redis", fake_redis)
    monkeypatch.setattr(main.scan_library, "apply_async", lambda args, task_id: None)
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(
            source_id=source.id,
            status="queued",
            created_at=datetime.now(timezone.utc) - timedelta(minutes=20),
        )
        db.add(scan)
        db.commit()
        scan_id = scan.id
    fake_redis.values[f"scans:queued:library:{scan_id}"] = str(
        int((datetime.now(timezone.utc) - timedelta(minutes=20)).timestamp())
    )

    result = client.get("/api/scans").json()[0]
    assert result["task_state"] == "stale_queue"
    assert result["recovery_available"] is True

    recovered = client.post(f"/api/scans/{scan_id}/recover")

    assert recovered.status_code == 202
    assert f"scans:queued:library:{scan_id}" not in fake_redis.values


def test_recent_retry_queue_marker_prevents_false_scan_recovery(
    test_client, monkeypatch
) -> None:
    client, test_session = test_client

    class FakeRedis:
        def __init__(self):
            self.values = {}

        def get(self, key):
            return self.values.get(key)

        def scan_iter(self, _pattern):
            return []

        def hgetall(self, _key):
            return {}

    fake_redis = FakeRedis()
    monkeypatch.setattr(main, "control_redis", fake_redis)
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(
            source_id=source.id,
            status="queued",
            created_at=datetime.now(timezone.utc) - timedelta(hours=1),
        )
        db.add(scan)
        db.commit()
        scan_id = scan.id
    fake_redis.values[main._queued_library_scan_key(scan_id)] = str(
        int(datetime.now(timezone.utc).timestamp())
    )

    reported_scan = client.get("/api/scans").json()[0]

    assert reported_scan["task_state"] == "queued"
    assert reported_scan["recovery_available"] is False


def test_celery_retry_state_prevents_false_scan_recovery(
    test_client, monkeypatch
) -> None:
    client, test_session = test_client

    class FakeRedis:
        def scan_iter(self, _pattern):
            return []

        def hgetall(self, _key):
            return {}

        def get(self, _key):
            return None

    monkeypatch.setattr(main, "control_redis", FakeRedis())
    monkeypatch.setattr(
        main,
        "celery_app",
        SimpleNamespace(
            AsyncResult=lambda _task_id: SimpleNamespace(state="RETRY")
        ),
    )
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(
            source_id=source.id,
            status="queued",
            created_at=datetime.now(timezone.utc) - timedelta(hours=1),
        )
        db.add(scan)
        db.commit()
        scan_id = scan.id

    reported_scan = client.get("/api/scans").json()[0]

    assert reported_scan["id"] == str(scan_id)
    assert reported_scan["task_state"] == "queued"
    assert reported_scan["recovery_available"] is False


def test_pending_library_item_is_reported_as_queued(test_client, monkeypatch) -> None:
    client, test_session = test_client

    class FakeRedis:
        def get(self, _key):
            return None

        def scan_iter(self, _pattern):
            return []

        def hgetall(self, _key):
            return {}

    monkeypatch.setattr(main, "control_redis", FakeRedis())
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="scanning")
        db.add(scan)
        db.flush()
        db.add(
            ScanItem(
                scan_type="library",
                scan_id=scan.id,
                item_kind="file",
                relative_path="queued.jpg",
                file_path="/photos/queued.jpg",
                status="queued",
            )
        )
        db.commit()

    result = client.get("/api/scans").json()[0]

    assert result["task_state"] == "queued"


def test_scan_recovery_refuses_while_worker_task_is_reported(
    test_client, monkeypatch
) -> None:
    client, test_session = test_client
    scan_id = uuid4()

    class FakeRedis:
        def get(self, _key):
            return None

        def scan_iter(self, pattern):
            if pattern == "workers:active:*":
                return ["workers:active:worker-one:task-1"]
            return []

        def hgetall(self, _key):
            return {
                "task_name": "app.scan_library",
                "scan_id": str(scan_id),
                "stage": "Scanning library files",
                "current_path": "/photos/current.jpg",
            }

    monkeypatch.setattr(main, "control_redis", FakeRedis())
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        db.add(
            Scan(
                id=scan_id,
                source_id=source.id,
                status="scanning",
                created_at=datetime.now(timezone.utc) - timedelta(hours=1),
            )
        )
        db.commit()

    blocked = client.post("/api/scans")
    assert blocked.status_code == 409
    assert "Scanning library files" in blocked.json()["detail"]
    assert "/photos/current.jpg" in blocked.json()["detail"]

    response = client.post(f"/api/scans/{scan_id}/recover")

    assert response.status_code == 409
    assert "Scanning library files" in response.json()["detail"]
    assert "/photos/current.jpg" in response.json()["detail"]


def test_older_empty_scan_cannot_override_a_newer_scan(test_client) -> None:
    client, test_session = test_client
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        empty_scan = Scan(
            source_id=source.id,
            status="confirm_empty",
            created_at=datetime(2025, 1, 1),
        )
        newer_scan = Scan(
            source_id=source.id,
            status="completed",
            created_at=datetime(2025, 1, 2),
        )
        db.add_all([empty_scan, newer_scan])
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path="/photos/returned.jpg",
            file_name="returned.jpg",
            availability="available",
            last_seen_scan_id=newer_scan.id,
        )
        db.add(photo)
        db.commit()
        empty_scan_id = empty_scan.id
        photo_id = photo.id

    response = client.post(f"/api/scans/{empty_scan_id}/confirm-empty")

    assert response.status_code == 409
    with test_session() as db:
        assert db.scalar(select(Photo).where(Photo.id == photo_id)).availability == "available"


def test_library_report_groups_photo_attributes(test_client, monkeypatch) -> None:
    client, test_session = test_client
    monkeypatch.setattr(main.settings, "photo_root", Path("/photos"))
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        db.add_all(
            [
                Photo(
                    source_id=source.id,
                    file_path="/photos/2020/a.jpg",
                    file_name="a.jpg",
                    file_size=100,
                    captured_at=datetime(2020, 5, 2),
                    camera_make="Acme",
                    camera_model="One",
                    latitude=1,
                    longitude=2,
                ),
                Photo(
                    source_id=source.id,
                    file_path="/photos/root.png",
                    file_name="root.png",
                    file_size=50,
                    camera_make=None,
                    camera_model=None,
                ),
                Photo(
                    source_id=source.id,
                    file_path="/outside/other.gif",
                    file_name="other.gif",
                    file_size=25,
                ),
            ]
        )
        db.commit()

    response = client.get("/api/reports/library")

    assert response.status_code == 200
    report = response.json()
    assert (report["total_photos"], report["total_bytes"]) == (3, 175)
    assert report["by_root_folder"] == [
        {"name": "(library root)", "photos": 1, "bytes": 50},
        {"name": "(outside library root)", "photos": 1, "bytes": 25},
        {"name": "2020", "photos": 1, "bytes": 100},
    ]
    assert report["by_year"] == [
        {"name": "Unknown", "photos": 2, "bytes": 75},
        {"name": "2020", "photos": 1, "bytes": 100},
    ]
    assert report["by_year_month"][1]["name"] == "2020-05"
    assert {bucket["name"]: bucket["photos"] for bucket in report["by_location"]} == {
        "GPS present": 1,
        "GPS missing": 2,
    }
    assert {bucket["name"]: bucket["photos"] for bucket in report["by_file_type"]} == {
        ".jpg": 1,
        ".png": 1,
        ".gif": 1,
    }


def test_library_preview_issues_reports_retry_state_and_paginates(
    test_client, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    preview_root = tmp_path / "previews"
    preview_root.mkdir()
    monkeypatch.setattr(main.settings, "photo_root", photo_root)
    monkeypatch.setattr(main.settings, "preview_root", preview_root)

    ready_path = photo_root / "failed.jpg"
    ready_path.write_bytes(b"present")
    stuck_path = photo_root / "stuck.jpg"
    stuck_path.write_bytes(b"present")
    active_path = photo_root / "active.jpg"
    active_path.write_bytes(b"present")
    queued_path = photo_root / "queued.jpg"
    queued_path.write_bytes(b"present")
    no_preview_path = photo_root / "no-preview.jpg"
    no_preview_path.write_bytes(b"present")
    healthy_path = photo_root / "healthy.jpg"
    healthy_path.write_bytes(b"present")

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        failed = Photo(
            source_id=source.id,
            file_path=str(ready_path),
            file_name=ready_path.name,
            processing_status="failed",
            processing_error="Could not decode image",
        )
        stuck = Photo(
            source_id=source.id,
            file_path=str(stuck_path),
            file_name=stuck_path.name,
            processing_status="processing",
        )
        active = Photo(
            source_id=source.id,
            file_path=str(active_path),
            file_name=active_path.name,
            processing_status="processing",
        )
        queued = Photo(
            source_id=source.id,
            file_path=str(queued_path),
            file_name=queued_path.name,
            processing_status="queued",
        )
        no_preview = Photo(
            source_id=source.id,
            file_path=str(no_preview_path),
            file_name=no_preview_path.name,
            processing_status="complete",
        )
        unavailable = Photo(
            source_id=source.id,
            file_path=str(photo_root / "missing.jpg"),
            file_name="missing.jpg",
            processing_status="failed",
        )
        healthy = Photo(
            source_id=source.id,
            file_path=str(healthy_path),
            file_name=healthy_path.name,
            processing_status="complete",
            thumbnail_path=str(preview_root / "placeholder.jpg"),
        )
        db.add_all([failed, stuck, active, queued, no_preview, unavailable, healthy])
        db.flush()
        scan = Scan(source_id=source.id, status="scanning")
        db.add(scan)
        db.flush()
        active_job = PhotoJob(
            scan_id=scan.id,
            photo_id=active.id,
            status="processing",
        )
        queued_job = PhotoJob(
            scan_id=scan.id,
            photo_id=queued.id,
            status="queued",
        )
        db.add_all([active_job, queued_job])
        db.commit()
        active_job_id = str(active_job.id)
        library_preview_path(preview_root, healthy.id).parent.mkdir()
        library_preview_path(preview_root, healthy.id).write_bytes(b"valid cache entry")

    class ActiveTaskRedis:
        def scan_iter(self, pattern):
            if pattern == "workers:heartbeat:*":
                return ["workers:heartbeat:worker-one"]
            if pattern in {"workers:active:*", "workers:active:worker-one:*"}:
                return ["workers:active:worker-one:active-job"]
            return []

        def hgetall(self, key):
            if key == "workers:heartbeat:worker-one":
                return {"heartbeat_at": datetime.now(timezone.utc).isoformat()}
            if key == "workers:active:worker-one:active-job":
                return {"task_name": "app.process_photo", "task_id": active_job_id}
            return {}

        def delete(self, _key):
            return 0

    monkeypatch.setattr(main, "control_redis", ActiveTaskRedis())

    response = client.get("/api/reports/library/preview-issues?limit=2&offset=0")
    assert response.status_code == 200
    report = response.json()
    assert report["total"] == 6
    assert report["retryable"] == 3
    assert len(report["items"]) == 2
    assert report["items"][0]["file_name"] == "active.jpg"
    assert report["items"][0]["retry_state"] == "processing"
    assert report["items"][1]["file_name"] == "failed.jpg"
    assert report["items"][1]["processing_error"] == "Could not decode image"

    later_page = client.get("/api/reports/library/preview-issues?limit=10&offset=2")
    assert [item["retry_state"] for item in later_page.json()["items"]] == [
        "unavailable",
        "ready",
        "queued",
        "ready",
    ]


def test_photo_rescan_invalidates_source_summary(
    test_client, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    photo_path = photo_root / "photo.jpg"
    photo_path.write_bytes(b"original")
    monkeypatch.setattr(main.settings, "photo_root", photo_root)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_path),
            file_name=photo_path.name,
            processing_status="failed",
        )
        db.add(photo)
        db.commit()
        photo_id = photo.id

    invalidations = []
    monkeypatch.setattr(
        main,
        "mark_source_inventory_stale",
        lambda redis, paths=None: invalidations.append(redis),
    )
    class EmptyWorkerRedis:
        def scan_iter(self, _pattern):
            return []

        def hgetall(self, _key):
            return {}

        def get(self, _key):
            return None

    monkeypatch.setattr(main, "control_redis", EmptyWorkerRedis())
    monkeypatch.setattr(
        main.process_photo, "apply_async", lambda *_args, **_kwargs: None
    )

    response = client.post(f"/api/photos/{photo_id}/rescan")

    assert response.status_code == 202
    assert invalidations == [main.control_redis]


def test_bulk_preview_retry_queues_accessible_issues_and_skips_active_or_missing(
    test_client, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    preview_root = tmp_path / "previews"
    preview_root.mkdir()
    monkeypatch.setattr(main.settings, "photo_root", photo_root)
    monkeypatch.setattr(main.settings, "preview_root", preview_root)
    ready_path = photo_root / "failed.jpg"
    ready_path.write_bytes(b"present")
    stuck_path = photo_root / "stuck.jpg"
    stuck_path.write_bytes(b"present")
    active_path = photo_root / "active.jpg"
    active_path.write_bytes(b"present")
    queued_path = photo_root / "queued.jpg"
    queued_path.write_bytes(b"present")
    no_preview_path = photo_root / "no-preview.jpg"
    no_preview_path.write_bytes(b"present")

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        failed = Photo(
            source_id=source.id,
            file_path=str(ready_path),
            file_name=ready_path.name,
            processing_status="failed",
            processing_error="decode failed",
        )
        stuck = Photo(
            source_id=source.id,
            file_path=str(stuck_path),
            file_name=stuck_path.name,
            processing_status="processing",
        )
        active = Photo(
            source_id=source.id,
            file_path=str(active_path),
            file_name=active_path.name,
            processing_status="processing",
        )
        queued = Photo(
            source_id=source.id,
            file_path=str(queued_path),
            file_name=queued_path.name,
            processing_status="queued",
        )
        no_preview = Photo(
            source_id=source.id,
            file_path=str(no_preview_path),
            file_name=no_preview_path.name,
            processing_status="complete",
        )
        unavailable = Photo(
            source_id=source.id,
            file_path=str(photo_root / "missing.jpg"),
            file_name="missing.jpg",
            processing_status="failed",
        )
        db.add_all([failed, stuck, active, queued, no_preview, unavailable])
        db.flush()
        active_scan = Scan(source_id=source.id, status="scanning")
        stale_scan = Scan(source_id=source.id, status="failed")
        db.add_all([active_scan, stale_scan])
        db.flush()
        active_job = PhotoJob(
            scan_id=active_scan.id, photo_id=active.id, status="processing"
        )
        stale_job = PhotoJob(
            scan_id=stale_scan.id, photo_id=stuck.id, status="processing"
        )
        queued_job = PhotoJob(
            scan_id=active_scan.id, photo_id=queued.id, status="queued"
        )
        db.add_all([active_job, stale_job, queued_job])
        db.commit()
        active_job_id = str(active_job.id)
        failed_id = failed.id
        stuck_id = stuck.id

    class ActiveTaskRedis:
        def scan_iter(self, pattern):
            if pattern == "workers:heartbeat:*":
                return ["workers:heartbeat:worker-one"]
            if pattern in {"workers:active:*", "workers:active:worker-one:*"}:
                return ["workers:active:worker-one:active-job"]
            return []

        def hgetall(self, key):
            if key == "workers:heartbeat:worker-one":
                return {"heartbeat_at": datetime.now(timezone.utc).isoformat()}
            if key == "workers:active:worker-one:active-job":
                return {"task_name": "app.process_photo", "task_id": active_job_id}
            return {}

        def delete(self, _key):
            return 0

    enqueued = []
    monkeypatch.setattr(main, "control_redis", ActiveTaskRedis())
    invalidations = []
    monkeypatch.setattr(
        main,
        "mark_source_inventory_stale",
        lambda redis, paths=None: invalidations.append(redis),
    )
    monkeypatch.setattr(
        main.process_photo,
        "apply_async",
        lambda args, task_id: enqueued.append((args, task_id)),
    )

    response = client.post("/api/reports/library/preview-issues/retry")

    assert response.status_code == 200
    result = response.json()
    assert result["queued"] == 3
    assert result["skipped_unavailable"] == 1
    assert result["skipped_active"] == 2
    assert result["enqueue_errors"] == []
    assert len(result["scan_ids"]) == 1
    assert len(enqueued) == 3
    assert invalidations == [main.control_redis]
    with test_session() as db:
        assert db.get(Photo, failed_id).processing_status == "queued"
        assert db.get(Photo, stuck_id).processing_status == "queued"
        old_stuck_job = db.scalar(
            select(PhotoJob).where(PhotoJob.photo_id == stuck_id)
        )
        assert old_stuck_job.status == "failed"
        retry_scan = db.get(Scan, UUID(result["scan_ids"][0]))
        assert retry_scan.jobs_total == 3
        assert retry_scan.status == "queued"


def test_bulk_preview_retry_surfaces_enqueue_errors(
    test_client, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    preview_root = tmp_path / "previews"
    preview_root.mkdir()
    monkeypatch.setattr(main.settings, "preview_root", preview_root)
    photo_path = photo_root / "failed.jpg"
    photo_path.write_bytes(b"present")
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_path),
            file_name=photo_path.name,
            processing_status="failed",
        )
        db.add(photo)
        db.commit()
        photo_id = photo.id

    class EmptyActiveTaskRedis:
        def __init__(self):
            self.values = {}

        def get(self, key):
            return self.values.get(key)

        def set(self, key, value, ex=None, nx=False):
            if nx and key in self.values:
                return False
            self.values[key] = value
            return True

        def scan_iter(self, _pattern):
            return []

        def hgetall(self, _key):
            return {}

        def delete(self, _key):
            return 0

        def incr(self, key):
            value = int(self.values.get(key, "0")) + 1
            self.values[key] = str(value)
            return value

    def fail_enqueue(*_args, **_kwargs):
        raise OSError("broker unavailable")

    monkeypatch.setattr(main, "control_redis", EmptyActiveTaskRedis())
    monkeypatch.setattr(main.process_photo, "apply_async", fail_enqueue)

    response = client.post("/api/reports/library/preview-issues/retry")

    assert response.status_code == 200
    result = response.json()
    assert result["queued"] == 0
    assert len(result["enqueue_errors"]) == 1
    assert "broker unavailable" in result["enqueue_errors"][0]
    with test_session() as db:
        photo = db.get(Photo, photo_id)
        assert photo.processing_status == "failed"
        assert "Could not enqueue preview retry" in photo.processing_error


def test_recover_processing_jobs_reuses_verified_results_and_queues_incomplete(
    test_client, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    preview_root = tmp_path / "previews"
    preview_root.mkdir()
    monkeypatch.setattr(main.settings, "photo_root", photo_root)
    monkeypatch.setattr(main.settings, "preview_root", preview_root)

    active_path = photo_root / "active.jpg"
    active_path.write_bytes(b"active")
    queued_path = photo_root / "queued.jpg"
    queued_path.write_bytes(b"queued")
    incomplete_path = photo_root / "incomplete.jpg"
    incomplete_path.write_bytes(b"incomplete")
    missing_path = photo_root / "missing.jpg"
    verified_path = photo_root / "verified.jpg"
    verified_path.write_bytes(b"verified")

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="failed", error="old scan failure")
        db.add(scan)
        db.flush()
        verified_photo = Photo(
            source_id=source.id,
            file_path=str(verified_path),
            file_name=verified_path.name,
            processing_status="complete",
        )
        incomplete_photo = Photo(
            source_id=source.id,
            file_path=str(incomplete_path),
            file_name=incomplete_path.name,
            processing_status="processing",
        )
        missing_photo = Photo(
            source_id=source.id,
            file_path=str(missing_path),
            file_name=missing_path.name,
            processing_status="processing",
        )
        active_photo = Photo(
            source_id=source.id,
            file_path=str(active_path),
            file_name=active_path.name,
            processing_status="processing",
        )
        queued_photo = Photo(
            source_id=source.id,
            file_path=str(queued_path),
            file_name=queued_path.name,
            processing_status="processing",
        )
        db.add_all(
            [verified_photo, incomplete_photo, missing_photo, active_photo, queued_photo]
        )
        db.flush()
        verified_jobs = [
            PhotoJob(scan_id=scan.id, photo_id=verified_photo.id, status="processing")
            for _ in range(2)
        ]
        incomplete_job = PhotoJob(
            scan_id=scan.id, photo_id=incomplete_photo.id, status="processing"
        )
        missing_job = PhotoJob(
            scan_id=scan.id, photo_id=missing_photo.id, status="processing"
        )
        active_job = PhotoJob(
            scan_id=scan.id, photo_id=active_photo.id, status="processing"
        )
        duplicate_active_job = PhotoJob(
            scan_id=scan.id, photo_id=active_photo.id, status="processing"
        )
        stale_queued_photo_job = PhotoJob(
            scan_id=scan.id, photo_id=queued_photo.id, status="processing"
        )
        queued_job = PhotoJob(
            scan_id=scan.id, photo_id=queued_photo.id, status="queued"
        )
        db.add_all(
            [
                *verified_jobs,
                incomplete_job,
                missing_job,
                active_job,
                duplicate_active_job,
                stale_queued_photo_job,
                queued_job,
            ]
        )
        db.flush()
        fingerprint = PhotoFingerprint(
            photo_id=verified_photo.id,
            file_size=verified_path.stat().st_size,
            modified_ns=verified_path.stat().st_mtime_ns,
            sha256="a" * 64,
        )
        db.add(fingerprint)
        library_preview_path(preview_root, verified_photo.id).parent.mkdir()
        library_preview_path(preview_root, verified_photo.id).write_bytes(b"preview")
        db.commit()
        scan_id = scan.id
        active_job_id = str(active_job.id)
        verified_job_ids = [job.id for job in verified_jobs]
        incomplete_job_id = incomplete_job.id
        missing_job_id = missing_job.id
        missing_photo_id = missing_photo.id
        active_job_id_uuid = active_job.id
        queued_stale_job_id = stale_queued_photo_job.id

    class ActiveTaskRedis:
        def scan_iter(self, pattern):
            if pattern == "workers:heartbeat:*":
                return ["workers:heartbeat:worker-one"]
            if pattern in {"workers:active:*", "workers:active:worker-one:*"}:
                return ["workers:active:worker-one:active-job"]
            return []

        def hgetall(self, key):
            if key == "workers:heartbeat:worker-one":
                return {"heartbeat_at": datetime.now(timezone.utc).isoformat()}
            if key == "workers:active:worker-one:active-job":
                return {"task_name": "app.process_photo", "task_id": active_job_id}
            return {}

        def delete(self, _key):
            return 0

    enqueued = []
    monkeypatch.setattr(main, "control_redis", ActiveTaskRedis())
    invalidations = []
    monkeypatch.setattr(
        main,
        "mark_source_inventory_stale",
        lambda redis, paths=None: invalidations.append(redis),
    )
    monkeypatch.setattr(
        main.process_photo,
        "apply_async",
        lambda args, task_id: enqueued.append((args, task_id)),
    )

    response = client.post("/api/jobs/recover-processing")

    assert response.status_code == 200
    result = response.json()
    assert result["stale_jobs_found"] == 7
    assert result["reused"] == 2
    assert result["queued"] == 1
    assert result["skipped_active"] == 3
    assert result["skipped_unavailable"] == 1
    assert len(result["scan_ids"]) == 1
    assert result["enqueue_errors"] == []
    assert len(enqueued) == 1
    assert invalidations == [main.control_redis]

    with test_session() as db:
        assert [db.get(PhotoJob, job_id).status for job_id in verified_job_ids] == [
            "complete",
            "complete",
        ]
        assert db.get(PhotoJob, incomplete_job_id).status == "failed"
        missing_job = db.get(PhotoJob, missing_job_id)
        assert missing_job.status == "failed"
        assert "Original unavailable" in missing_job.error
        assert db.get(PhotoJob, active_job_id_uuid).status == "processing"
        assert db.get(PhotoJob, queued_stale_job_id).status == "failed"
        recovery_scan = db.get(Scan, UUID(result["scan_ids"][0]))
        assert recovery_scan.status == "queued"
        assert recovery_scan.jobs_total == 1
        assert db.get(Scan, scan_id).status == "failed"
        assert db.get(Scan, scan_id).error == "old scan failure"
        incomplete_photo = db.scalar(
            select(Photo).where(Photo.file_path == str(incomplete_path))
        )
        assert incomplete_photo.processing_status == "queued"
        missing_photo = db.get(Photo, missing_photo_id)
        assert missing_photo.processing_status == "failed"
        assert "retry from Preview issues" in missing_photo.processing_error
        new_job = db.scalar(
            select(PhotoJob).where(PhotoJob.scan_id == recovery_scan.id)
        )
        assert enqueued[0] == ([str(new_job.id)], str(new_job.id))

    issues_response = client.get("/api/reports/library/preview-issues?limit=100")
    assert issues_response.status_code == 200
    missing_issue = next(
        item
        for item in issues_response.json()["items"]
        if item["id"] == str(missing_photo_id)
    )
    assert missing_issue["file_name"] == "missing.jpg"
    assert missing_issue["file_path"] == str(missing_path)
    assert missing_issue["processing_status"] == "failed"
    assert missing_issue["retry_state"] == "unavailable"
    assert "Original unavailable" in missing_issue["processing_error"]


def test_recover_processing_jobs_reports_enqueue_failures(
    test_client, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    original = photo_root / "retry.jpg"
    original.write_bytes(b"retry")
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            processing_status="processing",
        )
        scan = Scan(source_id=source.id, status="failed")
        db.add_all([photo, scan])
        db.flush()
        old_job = PhotoJob(scan_id=scan.id, photo_id=photo.id, status="processing")
        db.add(old_job)
        db.commit()
        photo_id = photo.id
        old_job_id = old_job.id

    class EmptyWorkerRedis:
        def __init__(self):
            self.values = {}

        def get(self, key):
            return self.values.get(key)

        def set(self, key, value, ex=None, nx=False):
            if nx and key in self.values:
                return False
            self.values[key] = value
            return True

        def scan_iter(self, _pattern):
            return []

        def hgetall(self, _key):
            return {}

        def delete(self, _key):
            return 0

        def incr(self, key):
            value = int(self.values.get(key, "0")) + 1
            self.values[key] = str(value)
            return value

    def fail_enqueue(*_args, **_kwargs):
        raise OSError("broker unavailable")

    monkeypatch.setattr(main, "control_redis", EmptyWorkerRedis())
    monkeypatch.setattr(main.process_photo, "apply_async", fail_enqueue)

    response = client.post("/api/jobs/recover-processing")

    assert response.status_code == 200
    result = response.json()
    assert result["queued"] == 0
    assert len(result["scan_ids"]) == 1
    assert len(result["enqueue_errors"]) == 1
    assert "broker unavailable" in result["enqueue_errors"][0]
    with test_session() as db:
        assert db.get(PhotoJob, old_job_id).status == "failed"
        photo = db.get(Photo, photo_id)
        assert photo.processing_status == "failed"
        assert "Could not enqueue recovery job" in photo.processing_error
        recovery_scan = db.get(Scan, UUID(result["scan_ids"][0]))
        assert recovery_scan.status == "failed"
        assert recovery_scan.jobs_finished == recovery_scan.jobs_total == 1


def test_recover_selected_processing_jobs_only_changes_selected_jobs(
    test_client, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    selected_path = photo_root / "TargetFolder" / "selected.jpg"
    selected_path.parent.mkdir()
    selected_path.write_bytes(b"selected-original")
    unselected_path = photo_root / "OtherFolder" / "unselected.jpg"
    unselected_path.parent.mkdir()
    unselected_path.write_bytes(b"unselected-original")
    reserved_path = photo_root / "TargetFolder" / "reserved.jpg"
    reserved_path.write_bytes(b"reserved-original")
    queued_path = photo_root / "TargetFolder" / "queued.jpg"
    queued_path.write_bytes(b"queued-original")

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="failed", scope_path="TargetFolder")
        db.add(scan)
        db.flush()
        photos = [
            Photo(
                source_id=source.id,
                file_path=str(path),
                file_name=path.name,
                processing_status="processing",
            )
            for path in (selected_path, unselected_path, reserved_path)
        ]
        db.add_all(photos)
        db.flush()
        jobs = [
            PhotoJob(scan_id=scan.id, photo_id=photo.id, status="processing")
            for photo in photos
        ]
        db.add_all(jobs)
        queued_photo = Photo(
            source_id=source.id,
            file_path=str(queued_path),
            file_name=queued_path.name,
            processing_status="queued",
        )
        db.add(queued_photo)
        db.flush()
        queued_job = PhotoJob(
            scan_id=scan.id,
            photo_id=queued_photo.id,
            status="queued",
        )
        db.add(queued_job)
        db.commit()
        selected_job_id, unselected_job_id, reserved_job_id = [
            job.id for job in jobs
        ]
        queued_job_id = queued_job.id

    class ReservedTaskRedis:
        hashes = {
            "workers:heartbeat:worker-one": {
                "heartbeat_at": datetime.now(timezone.utc).isoformat()
            },
            f"workers:reserved:worker-one:{reserved_job_id}": {
                "task_name": "app.process_photo",
                "task_id": str(reserved_job_id),
            },
        }

        def scan_iter(self, pattern):
            prefix = pattern.rstrip("*")
            return [key for key in self.hashes if key.startswith(prefix)]

        def hgetall(self, key):
            return self.hashes.get(key, {})

    enqueued = []
    monkeypatch.setattr(main, "control_redis", ReservedTaskRedis())
    monkeypatch.setattr(
        main,
        "mark_source_inventory_stale",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        main.process_photo,
        "apply_async",
        lambda args, task_id: enqueued.append((args, task_id)),
    )

    response = client.post(
        "/api/jobs/recover-selected",
        json={
            "job_ids": [
                str(selected_job_id),
                str(reserved_job_id),
                str(queued_job_id),
            ]
        },
    )

    assert response.status_code == 200
    result = response.json()
    assert result["stale_jobs_found"] == 2
    assert result["queued"] == 1
    assert result["skipped_active"] == 1
    assert result["skipped_not_orphaned"] == 1
    assert len(enqueued) == 1
    with test_session() as db:
        assert db.get(PhotoJob, selected_job_id).status == "failed"
        assert db.get(PhotoJob, unselected_job_id).status == "processing"
        assert db.get(PhotoJob, reserved_job_id).status == "processing"
        assert db.get(PhotoJob, queued_job_id).status == "queued"
        selected_photo_id = db.get(PhotoJob, selected_job_id).photo_id
        new_job = db.scalar(
            select(PhotoJob).where(
                PhotoJob.photo_id == selected_photo_id,
                PhotoJob.status == "queued",
            )
        )
        assert new_job is not None
        assert enqueued == [([str(new_job.id)], str(new_job.id))]
    assert selected_path.read_bytes() == b"selected-original"
    assert unselected_path.read_bytes() == b"unselected-original"
    assert reserved_path.read_bytes() == b"reserved-original"
    assert queued_path.read_bytes() == b"queued-original"

    duplicate_response = client.post(
        "/api/jobs/recover-selected",
        json={"job_ids": [str(unselected_job_id), str(unselected_job_id)]},
    )
    assert duplicate_response.status_code == 422
    with test_session() as db:
        assert db.get(PhotoJob, unselected_job_id).status == "processing"


def test_photo_search_filters_match_library_report_buckets(
    test_client, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    monkeypatch.setattr(main.settings, "photo_root", photo_root)
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        db.add_all(
            [
                Photo(
                    source_id=source.id,
                    file_path=str(photo_root / "2020" / "a.jpg"),
                    file_name="a.jpg",
                    captured_at=datetime(2020, 5, 2),
                    camera_make=" Acme ",
                    camera_model=" One ",
                    latitude=1,
                    longitude=2,
                ),
                Photo(
                    source_id=source.id,
                    file_path=str(photo_root / "2020" / "no-camera.png"),
                    file_name="no-camera.png",
                    captured_at=datetime(2020, 5, 20),
                    camera_make=" ",
                    camera_model=None,
                    latitude=1,
                ),
                Photo(
                    source_id=source.id,
                    file_path=str(photo_root / ".hidden"),
                    file_name=".hidden",
                    availability="missing",
                ),
                Photo(
                    source_id=source.id,
                    file_path=str(tmp_path / "outside.jpg"),
                    file_name="outside.jpg",
                    availability="missing",
                    captured_at=datetime(2021, 1, 1),
                    camera_make="Other",
                    camera_model="Two",
                ),
                Photo(
                    source_id=source.id,
                    file_path=str(tmp_path / "Photos" / "case.jpg"),
                    file_name="case.jpg",
                ),
            ]
        )
        db.commit()

    def paths(params: str) -> set[str]:
        response = client.get(f"/api/photos?include_missing=true&{params}")
        assert response.status_code == 200
        return {Path(photo["file_path"]).name for photo in response.json()}

    assert paths("root_folder=2020") == {"a.jpg", "no-camera.png"}
    assert paths("root_folder=%28library%20root%29") == {".hidden"}
    assert paths("root_folder=%28outside%20library%20root%29") == {
        "outside.jpg",
        "case.jpg",
    }
    assert paths("file_type=.jpg") == {"a.jpg", "outside.jpg", "case.jpg"}
    assert paths("file_type=Unknown") == {".hidden"}
    assert paths("camera_bucket=Acme%20One") == {"a.jpg"}
    assert paths("camera_bucket=Unknown") == {"no-camera.png", ".hidden", "case.jpg"}
    assert paths("capture_date_unknown=true") == {".hidden", "case.jpg"}
    assert paths("date_from=2020-05-01&date_to=2020-05-31") == {
        "a.jpg",
        "no-camera.png",
    }
    assert paths("date_from=2020-05-01&date_to=2020-05-31&root_folder=2020") == {
        "a.jpg",
        "no-camera.png",
    }
    assert paths("gps=present") == {"a.jpg"}
    assert paths("gps=missing") == {
        "no-camera.png",
        ".hidden",
        "outside.jpg",
        "case.jpg",
    }
    assert paths("file_type=.jpg&limit=1&offset=1") == {"a.jpg"}
    available_types = client.get("/api/photos?include_missing=false&file_type=.jpg")
    assert {Path(photo["file_path"]).name for photo in available_types.json()} == {
        "a.jpg",
        "case.jpg",
    }


def test_photo_search_random_sample_respects_requested_limit(test_client, tmp_path) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        db.add_all(
            [
                Photo(
                    source_id=source.id,
                    file_path=str(photo_root / f"photo-{index}.jpg"),
                    file_name=f"photo-{index}.jpg",
                )
                for index in range(20)
            ]
        )
        db.commit()

    response = client.get("/api/photos?random_sample=true&limit=16")
    assert response.status_code == 200
    photos = response.json()
    assert len(photos) == 16
    assert len({photo["id"] for photo in photos}) == 16


def test_orphaned_processing_job_list_filters_and_excludes_live_tasks(
    test_client, monkeypatch, tmp_path
) -> None:
    client, test_session = test_client
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    now = datetime.now(timezone.utc)
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        target_scan = Scan(
            source_id=source.id,
            scope_path="TargetFolder/Album/Trip",
            status="failed",
            error="A processing error",
        )
        other_scan = Scan(
            source_id=source.id,
            scope_path="OtherFolder",
            status="completed",
        )
        db.add_all([target_scan, other_scan])
        db.flush()

        def add_job(scan: Scan, relative_path: str, created_at: datetime, status="processing"):
            path = photo_root / relative_path
            photo = Photo(
                source_id=source.id,
                file_path=str(path),
                file_name=path.name,
            )
            db.add(photo)
            db.flush()
            job = PhotoJob(
                scan_id=scan.id,
                photo_id=photo.id,
                status=status,
                created_at=created_at,
            )
            db.add(job)
            db.flush()
            return photo, job

        _, first_target_job = add_job(
            target_scan, "TargetFolder/Album/one.jpg", now - timedelta(days=4)
        )
        _, second_target_job = add_job(
            target_scan, "TargetFolder/Album/two.jpg", now - timedelta(days=3)
        )
        _, other_job = add_job(
            other_scan, "OtherFolder/three.jpg", now - timedelta(days=2)
        )
        active_photo, active_job = add_job(
            target_scan, "TargetFolder/active.jpg", now - timedelta(days=1)
        )
        active_duplicate_job = PhotoJob(
            scan_id=target_scan.id,
            photo_id=active_photo.id,
            status="processing",
            created_at=now,
        )
        _, reserved_job = add_job(
            target_scan, "TargetFolder/reserved.jpg", now - timedelta(hours=1)
        )
        db.add(active_duplicate_job)
        db.commit()
        active_job_id = str(active_job.id)
        reserved_job_id = str(reserved_job.id)
        expected_target_job_ids = {
            str(first_target_job.id),
            str(second_target_job.id),
        }

    class LiveTaskRedis:
        hashes = {
            "workers:heartbeat:worker-one": {
                "heartbeat_at": datetime.now(timezone.utc).isoformat()
            },
        }

        def get(self, _key):
            return None

        def scan_iter(self, pattern):
            prefix = pattern.rstrip("*")
            return [key for key in self.hashes if key.startswith(prefix)]

        def hgetall(self, key):
            return self.hashes.get(key, {})

    LiveTaskRedis.hashes.update(
        {
            "workers:active:worker-one:active-job": {
                "task_name": "app.process_photo",
                "task_id": active_job_id,
            },
            f"workers:reserved:worker-one:{reserved_job_id}": {
                "task_name": "app.process_photo",
                "task_id": reserved_job_id,
            },
        }
    )
    monkeypatch.setattr(main, "control_redis", LiveTaskRedis())

    page = client.get("/api/jobs/orphaned-processing?limit=1&offset=0")
    assert page.status_code == 200
    assert page.json()["total"] == 3
    assert len(page.json()["items"]) == 1
    second_page = client.get("/api/jobs/orphaned-processing?limit=1&offset=1").json()
    assert second_page["total"] == 3
    assert second_page["items"][0]["id"] != page.json()["items"][0]["id"]

    all_items = client.get("/api/jobs/orphaned-processing?limit=10").json()["items"]
    assert {item["id"] for item in all_items} == {
        *expected_target_job_ids,
        str(other_job.id),
    }
    assert all(item["id"] != str(active_duplicate_job.id) for item in all_items)
    assert all(item["id"] != reserved_job_id for item in all_items)

    target_folder = client.get(
        "/api/jobs/orphaned-processing?limit=10&folder=TargetFolder"
    ).json()
    assert target_folder["total"] == 2
    assert {item["folder"] for item in target_folder["items"]} == {"TargetFolder"}
    assert {item["scan_scope_path"] for item in target_folder["items"]} == {
        "TargetFolder/Album/Trip"
    }
    assert {item["scan_error"] for item in target_folder["items"]} == {
        "A processing error"
    }
    scoped = client.get(
        "/api/jobs/orphaned-processing?limit=10&scan_scope=Album/Trip"
    ).json()
    assert scoped["total"] == 2
    worker_state = client.get("/api/workers")
    assert worker_state.status_code == 200
    assert worker_state.json()["processing_jobs"] == 6
    assert worker_state.json()["live_processing_jobs"] == 3
    assert worker_state.json()["orphaned_processing_jobs"] == 3


def test_worker_activity_includes_worker_heartbeat_and_recent_errors(test_client, monkeypatch) -> None:
    client, test_session = test_client
    inbox_processing_item_id = uuid4()
    inbox_match_item_id = uuid4()
    inbox_queued_item_id = uuid4()
    inbox_stale_item_id = uuid4()
    inbox_match_retry_item_id = uuid4()
    inbox_failed_item_id = uuid4()
    inbox_completed_match_item_id = uuid4()

    class FakeRedis:
        def get(self, key):
            return None

        def scan_iter(self, pattern):
            if pattern == "workers:heartbeat:*":
                return ["workers:heartbeat:worker-one"]
            if pattern == "workers:active:worker-one:*":
                return [
                    f"workers:active:worker-one:{job_id}",
                    f"workers:active:worker-one:{inbox_processing_item_id}",
                    f"workers:active:worker-one:{inbox_match_item_id}",
                    f"workers:active:worker-one:{inbox_stale_item_id}",
                ]
            return []

        def hgetall(self, key):
            if key == "workers:heartbeat:worker-one":
                return {"heartbeat_at": datetime.now(timezone.utc).isoformat()}
            if key == f"workers:active:worker-one:{job_id}":
                return {
                    "task_name": "app.process_photo",
                    "task_id": str(job_id),
                    "started_at": active_started_at.isoformat(),
                    "stage": "Generating preview",
                }
            if key == f"workers:active:worker-one:{inbox_processing_item_id}":
                return {
                    "task_name": "app.process_inbox_item",
                    "task_id": str(inbox_processing_item_id),
                    "scan_id": str(inbox_scan_id),
                    "started_at": active_started_at.isoformat(),
                    "stage": "Inspecting inbox file",
                }
            if key == f"workers:active:worker-one:{inbox_stale_item_id}":
                return {
                    "task_name": "app.process_inbox_item",
                    "task_id": str(inbox_stale_item_id),
                    "scan_id": str(inbox_scan_id),
                    "started_at": active_started_at.isoformat(),
                    "stage": "Inspecting inbox file",
                }
            if key == f"workers:active:worker-one:{inbox_match_item_id}":
                return {
                    "task_name": "app.process_inbox_match",
                    "task_id": str(inbox_match_item_id),
                    "scan_id": str(inbox_scan_id),
                    "started_at": active_started_at.isoformat(),
                    "stage": "Matching against Library",
                }
            return {}

    monkeypatch.setattr(main, "control_redis", FakeRedis())
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="scanning", jobs_total=3, jobs_finished=1)
        inbox_scan = InboxScan(status="scanning")
        completed_inbox_scan = InboxScan(status="completed")
        photo = Photo(
            source_id=source.id,
            file_path="/photos/broken.jpg",
            file_name="broken.jpg",
            file_size=12,
            processing_status="processing",
            processing_error="image file is truncated",
        )
        orphaned_photo = Photo(
            source_id=source.id,
            file_path="/photos/orphaned.jpg",
            file_name="orphaned.jpg",
            processing_status="processing",
        )
        db.add_all([scan, inbox_scan, completed_inbox_scan, photo, orphaned_photo])
        db.flush()
        inbox_scan_id = inbox_scan.id
        db.add_all(
            [
                ScanItem(
                    id=inbox_processing_item_id,
                    scan_type="inbox",
                    scan_id=inbox_scan.id,
                    item_kind="file",
                    relative_path="processing.jpg",
                    file_path="/inbox/processing.jpg",
                    status="processing",
                ),
                ScanItem(
                    id=inbox_match_item_id,
                    scan_type="inbox",
                    scan_id=inbox_scan.id,
                    item_kind="match",
                    relative_path="processing.jpg",
                    file_path="/inbox/processing.jpg",
                    status="processing",
                ),
                ScanItem(
                    id=inbox_queued_item_id,
                    scan_type="inbox",
                    scan_id=inbox_scan.id,
                    item_kind="file",
                    relative_path="queued.jpg",
                    file_path="/inbox/queued.jpg",
                    status="queued",
                ),
                ScanItem(
                    id=inbox_match_retry_item_id,
                    scan_type="inbox",
                    scan_id=inbox_scan.id,
                    item_kind="match_retry",
                    relative_path="retry.jpg",
                    file_path="/inbox/retry.jpg",
                    status="queued",
                ),
                ScanItem(
                    scan_type="library",
                    scan_id=scan.id,
                    item_kind="file",
                    relative_path="queued.jpg",
                    file_path="/photos/queued.jpg",
                    status="queued",
                ),
                ScanItem(
                    scan_type="library",
                    scan_id=scan.id,
                    item_kind="file",
                    relative_path="processing.jpg",
                    file_path="/photos/processing.jpg",
                    status="processing",
                ),
                ScanItem(
                    scan_type="inbox",
                    scan_id=completed_inbox_scan.id,
                    item_kind="file",
                    relative_path="stale.jpg",
                    file_path="/inbox/stale.jpg",
                    status="queued",
                ),
                ScanItem(
                    id=inbox_stale_item_id,
                    scan_type="inbox",
                    scan_id=inbox_scan.id,
                    item_kind="file",
                    relative_path="no-longer-processing.jpg",
                    file_path="/inbox/no-longer-processing.jpg",
                    status="queued",
                ),
                ScanItem(
                    id=inbox_failed_item_id,
                    scan_type="inbox",
                    scan_id=completed_inbox_scan.id,
                    item_kind="file",
                    relative_path="failed.jpg",
                    file_path="/inbox/failed.jpg",
                    status="failed",
                    error="Could not read image",
                ),
                ScanItem(
                    id=inbox_completed_match_item_id,
                    scan_type="inbox",
                    scan_id=completed_inbox_scan.id,
                    item_kind="match",
                    relative_path="completed-match.jpg",
                    file_path="/inbox/completed-match.jpg",
                    status="complete",
                ),
            ]
        )
        job = PhotoJob(
            scan_id=scan.id,
            photo_id=photo.id,
            status="processing",
            error="image file is truncated",
        )
        orphaned_job = PhotoJob(
            scan_id=scan.id,
            photo_id=orphaned_photo.id,
            status="processing",
        )
        db.add_all([job, orphaned_job])
        db.commit()
        job_id = job.id
        photo_id = photo.id
        active_started_at = datetime.now(timezone.utc)

    response = client.get("/api/workers")

    assert response.status_code == 200
    result = response.json()
    assert result["workers"][0]["name"] == "worker-one"
    assert result["workers"][0]["online"] is True
    assert result["workers"][0]["queue"] == "processing"
    assert result["processing_jobs"] == 2
    assert result["library_scan_items_queued"] == 1
    assert result["library_scan_items_processing"] == 1
    assert result["inbox_analysis_items_queued"] == 2
    assert result["inbox_analysis_items_processing"] == 1
    assert result["inbox_matching_items_queued"] == 1
    assert result["inbox_matching_items_processing"] == 1
    assert result["queued_scan_items"] == 4
    assert result["processing_scan_items"] == 3
    assert result["orphaned_processing_jobs"] == 1
    active_task = next(
        task
        for task in result["workers"][0]["active_tasks"]
        if task["task_name"] == "app.process_photo"
    )
    assert active_task["task_name"] == "app.process_photo"
    assert active_task["active_photo_path"] == "/photos/broken.jpg"
    assert active_task["active_stage"] == "Generating preview"
    assert datetime.fromisoformat(
        active_task["active_started_at"].replace("Z", "+00:00")
    ) == active_started_at
    assert active_task["active_scan_status"] == "scanning"
    assert active_task["active_scan_jobs_finished"] == 1
    assert active_task["active_scan_jobs_total"] == 3
    active_inbox_task = next(
        task
        for task in result["workers"][0]["active_tasks"]
        if task["task_name"] == "app.process_inbox_item"
    )
    assert active_inbox_task["task_id"] == str(inbox_processing_item_id)
    active_match_task = next(
        task
        for task in result["workers"][0]["active_tasks"]
        if task["task_name"] == "app.process_inbox_match"
    )
    assert active_match_task["task_id"] == str(inbox_match_item_id)
    assert active_match_task["active_stage"] == "Matching against Library"
    assert len(result["workers"][0]["active_tasks"]) == 3
    recent_photo_job = next(
        item for item in result["recent_jobs"] if item["photo_id"] == str(photo_id)
    )
    assert recent_photo_job["error"] == "image file is truncated"
    recent_processing_ids = {
        item["id"] for item in result["recent_inbox_processing"]
    }
    assert str(inbox_processing_item_id) in recent_processing_ids
    assert str(inbox_queued_item_id) in recent_processing_ids
    assert all(
        item["item_kind"] == "file" for item in result["recent_inbox_processing"]
    )
    failed_inbox_task = next(
        item
        for item in result["recent_inbox_processing"]
        if item["id"] == str(inbox_failed_item_id)
    )
    assert failed_inbox_task["status"] == "failed"
    assert failed_inbox_task["error"] == "Could not read image"
    recent_matching_ids = {
        item["id"] for item in result["recent_inbox_matching"]
    }
    assert str(inbox_match_item_id) in recent_matching_ids
    assert str(inbox_match_retry_item_id) in recent_matching_ids
    assert all(
        item["item_kind"] in {"match", "match_retry"}
        for item in result["recent_inbox_matching"]
    )
    completed_match_task = next(
        item
        for item in result["recent_inbox_matching"]
        if item["id"] == str(inbox_completed_match_item_id)
    )
    assert completed_match_task["status"] == "complete"
    photo_response = client.get("/api/photos")
    assert photo_response.json()[0]["processing_error"] == "image file is truncated"


def test_worker_activity_reports_current_queue_assignment(test_client, monkeypatch) -> None:
    client, _test_session = test_client
    queue_assignments = {
        "workers:queues:worker-video": '["video"]',
        "workers:queues:worker-matching": '["matching"]',
        "workers:queues:worker-processing": '["celery"]',
        "workers:queues:worker-traversal": '["traversal"]',
    }

    class FakeRedis:
        def get(self, key):
            return queue_assignments.get(key)

        def scan_iter(self, pattern):
            if pattern == "workers:heartbeat:*":
                return [
                    "workers:heartbeat:worker-video",
                    "workers:heartbeat:worker-matching",
                    "workers:heartbeat:worker-processing",
                    "workers:heartbeat:worker-traversal",
                ]
            return []

        def hgetall(self, key):
            return {
                "heartbeat_at": datetime.now(timezone.utc).isoformat(),
                "role": key.rsplit(":", 1)[-1].removeprefix("worker-"),
            }

    monkeypatch.setattr(main, "control_redis", FakeRedis())

    response = client.get("/api/workers")

    assert response.status_code == 200
    assert {
        worker["name"]: worker["queue"] for worker in response.json()["workers"]
    } == {
        "worker-video": "video",
        "worker-matching": "matching",
        "worker-processing": "processing",
        "worker-traversal": "traversal",
    }


def test_worker_task_telemetry_stage_updates_and_clears(monkeypatch) -> None:
    class FakeRedis:
        def __init__(self):
            self.values = {}

        def hset(self, key, field=None, value=None, mapping=None):
            if mapping:
                self.values.setdefault(key, {}).update(mapping)
            elif field is not None:
                self.values.setdefault(key, {})[field] = value

        def hget(self, key, field):
            return self.values.get(key, {}).get(field)

        def expire(self, key, _seconds):
            return key in self.values

        def delete(self, key):
            self.values.pop(key, None)

    fake_redis = FakeRedis()
    fake_redis.values["scans:queued:library:scan-1"] = "queued"
    monkeypatch.setattr(tasks, "control_redis", fake_redis)
    active_task = SimpleNamespace(
        request=SimpleNamespace(hostname="worker-one", args=["scan-1"]),
        name="app.scan_library",
    )

    tasks._record_active_task("task-1", active_task)
    first_key = "workers:active:worker-one:task-1"
    assert fake_redis.values[first_key]["task_id"] == "task-1"
    assert fake_redis.values[first_key]["scan_id"] == "scan-1"
    assert fake_redis.values[first_key]["started_at"]
    assert fake_redis.values[first_key]["stage"] == "Starting task"
    assert "scans:queued:library:scan-1" not in fake_redis.values

    tasks._set_active_task_stage("task-1", active_task, "Generating preview")
    assert fake_redis.values[first_key]["stage"] == "Generating preview"
    tasks._update_active_task(
        "task-1", active_task, current_path="/photos/current.jpg", library_files_discovered=7
    )
    assert fake_redis.values[first_key]["current_path"] == "/photos/current.jpg"
    assert fake_redis.values[first_key]["library_files_discovered"] == 7
    tasks._set_active_task_stage("task-2", active_task, "Stale task")
    assert fake_redis.values[first_key]["stage"] == "Generating preview"

    photo_task = SimpleNamespace(
        request=SimpleNamespace(hostname="worker-one", args=["job-1"]),
        name="app.process_photo",
    )
    tasks._record_active_task("task-2", photo_task)
    second_key = "workers:active:worker-one:task-2"
    assert "scan_id" not in fake_redis.values[second_key]
    assert fake_redis.values[first_key]["stage"] == "Generating preview"
    tasks._clear_active_task("task-2", photo_task)
    assert second_key not in fake_redis.values
    assert first_key in fake_redis.values
    tasks._clear_active_task("task-1", active_task)
    assert first_key not in fake_redis.values


def test_worker_activity_reports_concurrent_tasks(test_client, monkeypatch) -> None:
    client, test_session = test_client
    started_at = datetime.now(timezone.utc).isoformat()
    with test_session() as db:
        inbox_scan = InboxScan(status="scanning")
        db.add(inbox_scan)
        db.commit()
        inbox_scan_id = str(inbox_scan.id)
    active_tasks = {
        "workers:active:worker-one:task-1": {
            "task_id": "task-1",
            "task_name": "app.process_photo",
            "started_at": started_at,
            "stage": "Reading photo metadata",
            "current_path": "/photos/current.jpg",
            "library_files_discovered": "321",
            "library_jobs_queued": "42",
        },
        "workers:active:worker-one:task-2": {
            "task_id": "task-2",
            "task_name": "app.scan_inbox",
            "started_at": started_at,
            "stage": "Scanning inbox files",
            "scan_id": inbox_scan_id,
            "current_path": "/inbox/in-progress.jpg",
            "inbox_catalog_photos_checked": "125",
            "inbox_catalog_photos_total": "900",
            "inbox_visual_candidates_checked": "250",
            "inbox_visual_candidates_total": "1000",
            "inbox_items_checked": "36",
            "inbox_exact_matches": "12",
            "inbox_possible_matches": "7",
            "inbox_unmatched": "15",
            "inbox_damaged": "2",
        },
    }

    class FakeRedis:
        def get(self, _key):
            return None

        def scan_iter(self, pattern):
            if pattern == "workers:heartbeat:*":
                return ["workers:heartbeat:worker-one"]
            if pattern == "workers:active:worker-one:*":
                return list(active_tasks)
            return []

        def hgetall(self, key):
            if key == "workers:heartbeat:worker-one":
                return {"heartbeat_at": started_at}
            return active_tasks.get(key, {})

    monkeypatch.setattr(main, "control_redis", FakeRedis())

    response = client.get("/api/workers")

    assert response.status_code == 200
    tasks_reported = response.json()["workers"][0]["active_tasks"]
    assert {task["task_id"] for task in tasks_reported} == {"task-1", "task-2"}
    tasks_by_id = {task["task_id"]: task for task in tasks_reported}
    assert tasks_by_id["task-1"]["active_photo_path"] == "/photos/current.jpg"
    assert tasks_by_id["task-1"]["active_library_files_discovered"] == 321
    assert tasks_by_id["task-1"]["active_library_jobs_queued"] == 42
    inbox_task = tasks_by_id["task-2"]
    assert inbox_task["task_name"] == "app.scan_inbox"
    assert inbox_task["active_photo_path"] == "/inbox/in-progress.jpg"
    assert inbox_task["active_inbox_catalog_photos_checked"] == 125
    assert inbox_task["active_inbox_catalog_photos_total"] == 900
    assert inbox_task["active_inbox_visual_candidates_checked"] == 250
    assert inbox_task["active_inbox_visual_candidates_total"] == 1000
    assert inbox_task["active_inbox_items_checked"] == 36
    assert inbox_task["active_inbox_exact_matches"] == 12
    assert inbox_task["active_inbox_possible_matches"] == 7
    assert inbox_task["active_inbox_unmatched"] == 15
    assert inbox_task["active_inbox_damaged"] == 2


def test_worker_activity_keeps_task_visible_until_worker_clears_it(
    test_client, monkeypatch
) -> None:
    client, test_session = test_client
    started_at = datetime.now(timezone.utc).isoformat()
    task_id = uuid4()

    class FakeRedis:
        hashes = {
            "workers:heartbeat:worker-one": {
                "heartbeat_at": started_at,
            },
            f"workers:active:worker-one:{task_id}": {
                "task_id": str(task_id),
                "task_name": "app.process_photo",
                "started_at": started_at,
                "stage": "Saving catalog details",
            },
        }

        def get(self, _key):
            return None

        def scan_iter(self, pattern):
            prefix = pattern.rstrip("*")
            return [key for key in self.hashes if key.startswith(prefix)]

        def hgetall(self, key):
            return self.hashes.get(key, {})

    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="completed")
        photo = Photo(
            source_id=source.id,
            file_path="/photos/completed.jpg",
            file_name="completed.jpg",
            processing_status="complete",
        )
        db.add_all([scan, photo])
        db.flush()
        db.add(
            PhotoJob(
                id=task_id,
                scan_id=scan.id,
                photo_id=photo.id,
                status="complete",
            )
        )
        db.commit()

    monkeypatch.setattr(main, "control_redis", FakeRedis())

    response = client.get("/api/workers")

    assert response.status_code == 200
    worker = response.json()["workers"][0]
    assert len(worker["active_tasks"]) == 1
    active_task = worker["active_tasks"][0]
    assert active_task["task_id"] == str(task_id)
    assert active_task["task_name"] == "app.process_photo"
    assert active_task["active_photo_path"] == "/photos/completed.jpg"
    assert active_task["active_stage"] == "Saving catalog details"


def test_worker_activity_includes_library_scan_progress(test_client, monkeypatch) -> None:
    client, test_session = test_client

    class FakeRedis:
        def get(self, key):
            return None

        def scan_iter(self, pattern):
            if pattern == "workers:heartbeat:*":
                return ["workers:heartbeat:worker-one"]
            if pattern == "workers:active:worker-one:*":
                return [f"workers:active:worker-one:{celery_task_id}"]
            return []

        def hgetall(self, key):
            if key == "workers:heartbeat:worker-one":
                return {"heartbeat_at": datetime.now(timezone.utc).isoformat()}
            if key == f"workers:active:worker-one:{celery_task_id}":
                return {
                    "task_name": "app.scan_library",
                    "task_id": str(celery_task_id),
                    "scan_id": str(scan_id),
                    "started_at": datetime.now(timezone.utc).isoformat(),
                    "stage": "Scanning library files",
                }
            return {}

    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(
            source_id=source.id,
            status="scanning",
            jobs_total=12,
            jobs_finished=5,
        )
        db.add(scan)
        db.commit()
        scan_id = scan.id
        celery_task_id = uuid4()

    monkeypatch.setattr(main, "control_redis", FakeRedis())

    response = client.get("/api/workers")

    assert response.status_code == 200
    worker = response.json()["workers"][0]
    active_task = worker["active_tasks"][0]
    assert active_task["task_name"] == "app.scan_library"
    assert active_task["active_stage"] == "Scanning library files"
    assert active_task["active_scan_status"] == "scanning"
    assert active_task["active_scan_jobs_finished"] == 5
    assert active_task["active_scan_jobs_total"] == 12


def test_worker_activity_hides_workers_after_30_minutes_without_heartbeat(
    test_client, monkeypatch
) -> None:
    client, _ = test_client

    class FakeRedis:
        def get(self, key):
            return None

        def scan_iter(self, pattern):
            return [
                "workers:heartbeat:stale-worker",
                "workers:heartbeat:offline-worker",
            ]

        def hgetall(self, key):
            if key == "workers:heartbeat:stale-worker":
                stale = datetime.now(timezone.utc) - timedelta(minutes=31)
                return {"heartbeat_at": stale.isoformat()}
            if key == "workers:heartbeat:offline-worker":
                stale = datetime.now(timezone.utc) - timedelta(minutes=1)
                return {"heartbeat_at": stale.isoformat()}
            return {}

    monkeypatch.setattr(main, "control_redis", FakeRedis())

    response = client.get("/api/workers")

    assert response.status_code == 200
    workers = response.json()["workers"]
    assert len(workers) == 1
    assert workers[0]["name"] == "offline-worker"
    assert workers[0]["online"] is False
