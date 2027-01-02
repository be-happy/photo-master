from io import BytesIO
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4
from zipfile import ZIP_STORED, ZipFile

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from pydantic import SecretStr, ValidationError
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.config import Settings, SyncPeerConfig
from app.models import (
    AppSetting,
    Base,
    Photo,
    PhotoFingerprint,
    Source,
    SyncChange,
    SyncNode,
    SyncEntityState,
    SyncPeerLease,
    SyncPeerState,
    SyncSession,
    SyncSessionChange,
    SyncTrustedPeer,
    UnsupportedFile,
)
from app.schemas import (
    SyncApplyRequest,
    SyncChangeBatch,
    SyncResolution,
    SyncResolutionBatch,
    SyncResolvedState,
    SyncBaselineCommitRequest,
    SyncManifestRequest,
    SyncStateApplyBatch,
    SyncStateLookupRequest,
    SyncStateSnapshot,
    SyncVersionMerge,
)
from app import main
from app import synchronization


def _session_factory(tmp_path: Path, monkeypatch):
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    monkeypatch.setattr(
        synchronization,
        "get_settings",
        lambda: SimpleNamespace(photo_root=tmp_path, preview_root=tmp_path / "cache"),
    )
    synchronization.install_sync_tracking()
    return sessionmaker(bind=engine, expire_on_commit=False)


def _configure_sync_peer(
    session_factory, monkeypatch, remote_node_id: UUID, *, trusted: bool = True
) -> None:
    peer = SyncPeerConfig(
        id="peer",
        name="Peer",
        origin="https://peer.example",
        token="p" * 32,
    )
    monkeypatch.setattr(main.settings, "sync_peers", [peer])
    monkeypatch.setattr(
        main.settings, "sync_control_token", SecretStr("c" * 32)
    )
    if trusted:
        with session_factory() as db:
            db.add(
                SyncTrustedPeer(
                    peer_id=peer.id,
                    remote_url=peer.origin,
                    node_id=remote_node_id,
                )
            )
            db.commit()


def test_sync_peer_configuration_validates_credentials() -> None:
    settings = Settings(_env_file=None, sync_control_token="")
    assert settings.sync_control_token is None

    peer = {
        "id": "peer",
        "name": "Peer",
        "origin": "https://peer.example",
        "token": "p" * 32,
    }
    with pytest.raises(ValidationError, match="must use a distinct token"):
        Settings(
            _env_file=None,
            sync_peers=[
                peer,
                {
                    **peer,
                    "id": "second",
                    "name": "Second",
                    "origin": "https://other.example",
                },
            ],
        )
    with pytest.raises(ValidationError, match="HTTPS or HTTP to a private IP"):
        SyncPeerConfig(**{**peer, "origin": "http://peer.example"})


@pytest.mark.parametrize(
    "origin",
    [
        "https://peer.example",
        "http://192.168.18.5:8080",
        "http://10.0.0.5:8080",
        "http://[fd12:3456::5]:8080",
    ],
)
def test_sync_peer_configuration_accepts_https_or_private_ip_http(
    origin: str,
) -> None:
    peer = SyncPeerConfig(
        id="peer",
        name="Peer",
        origin=origin,
        token="p" * 32,
    )
    assert peer.origin == origin


@pytest.mark.parametrize(
    "origin",
    [
        "http://peer.example:8080",
        "http://8.8.8.8:8080",
        "http://169.254.1.5:8080",
        "http://[2001:4860:4860::8888]:8080",
        "http://user:password@192.168.18.5:8080",
        "http://192.168.18.5:8080/api",
        "http://192.168.18.5:8080/?token=secret",
        "http://192.168.18.5:8080/#fragment",
    ],
)
def test_sync_peer_configuration_rejects_non_private_ip_http(origin: str) -> None:
    with pytest.raises(ValidationError, match="HTTPS or HTTP to a private IP"):
        SyncPeerConfig(
            id="peer",
            name="Peer",
            origin=origin,
            token="p" * 32,
        )


def test_journals_multiple_library_entities_with_unique_sequences(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    with session_factory() as db:
        source = Source(root_path=str(tmp_path))
        db.add(source)
        db.flush()
        db.add_all(
            [
                Photo(
                    id=uuid4(),
                    source_id=source.id,
                    file_path=str(tmp_path / "photo.jpg"),
                    file_name="photo.jpg",
                    file_size=10,
                    availability="available",
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="archive/video.xyz",
                    extension=".xyz",
                    file_size=20,
                    modified_ns=30,
                    last_seen_scan_id=uuid4(),
                ),
                UnsupportedFile(
                    location="inbox",
                    relative_path="incoming.xyz",
                    extension=".xyz",
                    file_size=20,
                    modified_ns=30,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.flush()

        changes = db.scalars(select(SyncChange).order_by(SyncChange.sequence)).all()
        node = db.get(SyncNode, 1)

        assert [change.entity_type for change in changes] == ["photo", "unsupported"]
        assert [change.sequence for change in changes] == [1, 2]
        assert len({change.origin_node_id for change in changes}) == 1
        assert node is not None and node.sequence == 2


def test_local_sync_change_uses_fresh_node_sequence(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    node_id = uuid4()
    with session_factory() as db:
        db.add(SyncNode(id=1, node_id=node_id, sequence=1))
        db.commit()

    with session_factory() as stale_session:
        stale_node = stale_session.get(SyncNode, 1)
        assert stale_node is not None and stale_node.sequence == 1
        stale_session.commit()

        with session_factory() as writer:
            current_node = writer.get(SyncNode, 1)
            assert current_node is not None
            current_node.sequence = 2
            writer.commit()

        change = synchronization.record_change(
            stale_session,
            entity_type="unsupported",
            entity_key="unsupported:folder/file",
            payload={"file_size": 1},
        )
        assert change is not None
        stale_session.commit()

        assert change.sequence == 3
        current_node = stale_session.get(SyncNode, 1)
        assert current_node is not None and current_node.sequence == 3


def test_journals_fingerprint_after_its_photo_is_persisted(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    with session_factory() as db:
        source = Source(root_path=str(tmp_path))
        db.add(source)
        db.flush()
        photo = Photo(
            id=uuid4(),
            source_id=source.id,
            file_path=str(tmp_path / "photo.jpg"),
            file_name="photo.jpg",
            file_size=10,
            availability="available",
        )
        db.add(photo)
        db.flush()

        fingerprint = PhotoFingerprint(
            photo_id=photo.id,
            file_size=10,
            modified_ns=30,
            sha256="a" * 64,
        )
        db.add(fingerprint)
        db.flush()
        db.commit()

        changes = db.scalars(select(SyncChange).order_by(SyncChange.sequence)).all()

        assert [change.entity_type for change in changes] == ["photo", "fingerprint"]
        assert [change.sequence for change in changes] == [1, 2]
        assert changes[1].entity_key == "fingerprint:photo.jpg"


def test_seed_catalog_bootstraps_existing_records_once(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    with session_factory() as db:
        source = Source(root_path=str(tmp_path))
        db.add(source)
        db.flush()
        photo = Photo(
            id=uuid4(),
            source_id=source.id,
            file_path=str(tmp_path / "photo.jpg"),
            file_name="photo.jpg",
            file_size=10,
            availability="available",
        )
        db.info["catalog_sync_importing"] = True
        db.add_all(
            [
                photo,
                PhotoFingerprint(
                    photo_id=photo.id,
                    file_size=10,
                    modified_ns=30,
                    sha256="b" * 64,
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="archive/video.xyz",
                    extension=".xyz",
                    file_size=20,
                    modified_ns=30,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.commit()
        db.info.pop("catalog_sync_importing", None)

        synchronization.seed_catalog(db, batch_size=1)
        first_count = db.query(SyncChange).count()
        synchronization.seed_catalog(db, batch_size=1)
        changes = db.scalars(select(SyncChange).order_by(SyncChange.sequence)).all()

        assert first_count == 3
        assert len(changes) == 3
        assert [change.sequence for change in changes] == [1, 2, 3]
        assert {change.entity_type for change in changes} == {
            "photo",
            "fingerprint",
            "unsupported",
        }


def test_seed_catalog_batch_persists_its_cursor_and_bounds_work(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    with session_factory() as db:
        source = Source(root_path=str(tmp_path))
        db.add(source)
        db.flush()
        db.info["catalog_sync_importing"] = True
        db.add_all(
            Photo(
                source_id=source.id,
                file_path=str(tmp_path / f"{index}.jpg"),
                file_name=f"{index}.jpg",
                file_size=10,
                availability="available",
            )
            for index in range(3)
        )
        db.commit()
        db.info.pop("catalog_sync_importing", None)

        first = synchronization.seed_catalog_batch(db, batch_size=1)
        assert first == {
            "complete": False,
            "phase": "photos",
            "processed": 1,
            "total": 3,
        }
        assert db.query(SyncChange).count() == 1

        second = synchronization.seed_catalog_batch(db, batch_size=1)
        third = synchronization.seed_catalog_batch(db, batch_size=1)
        phase_change = synchronization.seed_catalog_batch(db, batch_size=1)
        complete = synchronization.seed_catalog_batch(db, batch_size=1)

        assert second["processed"] == 2
        assert third["processed"] == 3
        assert phase_change["phase"] == "unsupported"
        assert complete["complete"] is True
        assert db.query(SyncChange).count() == 3


def test_seed_catalog_batch_caps_photo_and_fingerprint_records_at_500(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    with session_factory() as db:
        source = Source(root_path=str(tmp_path))
        db.add(source)
        db.flush()
        photos = [
            Photo(
                source_id=source.id,
                file_path=str(tmp_path / f"{index}.jpg"),
                file_name=f"{index}.jpg",
                file_size=10,
                availability="available",
            )
            for index in range(251)
        ]
        db.info["catalog_sync_importing"] = True
        db.add_all(photos)
        db.flush()
        db.add_all(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=10,
                modified_ns=30,
                sha256="b" * 64,
            )
            for photo in photos
        )
        db.commit()
        db.info.pop("catalog_sync_importing", None)

        first = synchronization.seed_catalog_batch(db, batch_size=500)
        assert first["processed"] == 250
        assert db.query(SyncChange).count() == 500

        second = synchronization.seed_catalog_batch(db, batch_size=500)
        assert second["processed"] == 251
        assert db.query(SyncChange).count() == 502


def test_remote_sync_json_response_is_size_limited(monkeypatch) -> None:
    class OversizedResponse:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def read(self, size: int) -> bytes:
            return b"x" * size

    monkeypatch.setattr(
        synchronization,
        "urlopen",
        lambda *_args, **_kwargs: OversizedResponse(),
    )

    with pytest.raises(RuntimeError, match="8 MiB limit"):
        synchronization.remote_request(
            "https://peer.example",
            "shared-secret",
            "/api/sync/changes",
        )


def test_remote_sync_requests_advertise_catalog_protocol(monkeypatch) -> None:
    captured_headers = {}

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def read(self, _size: int) -> bytes:
            return b"{}"

    def urlopen(request, **_kwargs):
        captured_headers.update(
            {name.lower(): value for name, value in request.header_items()}
        )
        return Response()

    monkeypatch.setattr(synchronization, "urlopen", urlopen)
    synchronization.remote_request(
        "https://peer.example",
        "shared-secret",
        "/api/sync/manifest",
        requester_node_id=uuid4(),
    )
    assert captured_headers["x-sync-catalog-protocol"] == "1"


def test_preview_advances_through_bounded_change_pages(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    remote_node_id = uuid4()
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    monkeypatch.setattr(
        main,
        "_remote_sync_identity",
        lambda *_args: {
            "node_id": str(remote_node_id),
            "sequence": 1501,
            "received_sequence": 0,
            "catalog_manifest_protocol": 1,
        },
    )
    requested_limits = []
    state_batch_sizes = []
    preview_step_calls = []
    entity_keys = sorted(
        f"unsupported:folder/{sequence}.bin" for sequence in range(1, 1502)
    )
    sequence_by_key = {
        f"unsupported:folder/{sequence}.bin": sequence
        for sequence in range(1, 1502)
    }

    def remote_request(_url, _token, path, **kwargs):
        if path == "/api/sync/seed":
            return {
                "complete": True,
                "phase": "complete",
                "processed": 0,
                "total": 0,
            }
        body = kwargs["body"]
        if path == "/api/sync/manifest":
            limit = body["limit"]
            requested_limits.append(limit)
            remaining = [
                key
                for key in entity_keys
                if body["after_key"] is None or key > body["after_key"]
            ]
            entries = remaining[:limit]
            return {
                "node_id": str(remote_node_id),
                "sequence": 1501,
                "total_entities": 1501,
                "entries": [
                {
                    "entity_key": key,
                    "entity_type": "unsupported",
                    "content_digest": synchronization.content_digest(
                        {"entity_type": "unsupported", "payload": None}
                    ),
                    "version": {str(remote_node_id): 1},
                    "deleted": True,
                    "last_sequence": sequence_by_key[key],
                }
                    for key in entries
                ],
                "next_cursor": entries[-1] if len(remaining) > limit else None,
            }
        assert path == "/api/sync/states"
        state_batch_sizes.append(len(body["entity_keys"]))
        return {
            "node_id": str(remote_node_id),
            "sequence": 1501,
            "states": [
                {
                    "sequence": sequence_by_key[key],
                    "origin_node_id": str(remote_node_id),
                    "origin_sequence": sequence_by_key[key],
                    "entity_key": key,
                    "entity_type": "unsupported",
                    "payload": None,
                    "version": {str(remote_node_id): 1},
                    "deleted": True,
                }
                for key in body["entity_keys"]
            ],
        }

    monkeypatch.setattr(main, "remote_request", remote_request)
    monkeypatch.setattr(main, "init_db", lambda: None)
    monkeypatch.setattr(main, "migrate_flat_previews", lambda *_args: None)
    monkeypatch.setattr(main.settings, "api_role", "sync")
    _configure_sync_peer(session_factory, monkeypatch, remote_node_id)
    monkeypatch.setattr(
        main, "_coordinate_peer_lease", lambda *_args: {"acquired": True}
    )
    headers = {"Authorization": f"Bearer {'c' * 32}"}

    with TestClient(main.app) as client:
        config_response = client.get("/api/sync/config")
        assert config_response.status_code == 200
        assert "p" * 32 not in config_response.text
        assert config_response.json()["peers"][0]["id"] == "peer"

        unauthorized = client.post(
            "/api/sync/preview",
            headers={"Authorization": f"Bearer {'p' * 32}"},
            json={"peer_id": "peer"},
        )
        assert unauthorized.status_code == 401

        response = client.post(
            "/api/sync/preview",
            headers=headers,
            json={"peer_id": "peer"},
        )
        assert response.status_code == 200
        assert len(response.content) < 2_000
        preview = response.json()
        assert preview["state"] == "seeding"
        assert "conflicts" not in preview
        premature_apply = client.post(
            f"/api/sync/{preview['id']}/apply",
            headers=headers,
            json={"confirmed": True},
        )
        assert premature_apply.status_code == 409

        for _ in range(12):
            if preview["state"] == "ready":
                break
            preview_step_calls.append(preview["id"])
            response = client.post(
                f"/api/sync/{preview['id']}/preview-step",
                headers=headers,
            )
            assert response.status_code == 200
            assert len(response.content) < 2_000
            preview = response.json()

        assert preview["state"] == "ready"
        assert preview["incoming_changes"] == 1501
        assert preview["conflicts_count"] == 0
        assert preview_step_calls
        conflict_page = client.get(
            f"/api/sync/{preview['id']}/conflicts",
            headers=headers,
        )
        assert conflict_page.status_code == 200
        assert conflict_page.json() == {
            "conflicts": [],
            "next_cursor": None,
            "total": 0,
            "resolved_count": 0,
        }

    assert requested_limits == [500, 500, 500, 500]
    assert max(state_batch_sizes) <= 25
    with session_factory() as db:
        assert (
            db.query(SyncSessionChange)
            .filter(SyncSessionChange.direction == "incoming")
            .count()
            == 1501
        )


def test_preview_restarts_when_conflict_policy_changes(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    remote_node_id = uuid4()
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    monkeypatch.setattr(
        main,
        "_remote_sync_identity",
        lambda *_args: {
            "node_id": str(remote_node_id),
            "sequence": 10,
            "received_sequence": 0,
            "catalog_manifest_protocol": 1,
        },
    )
    monkeypatch.setattr(main, "init_db", lambda: None)
    monkeypatch.setattr(main, "migrate_flat_previews", lambda *_args: None)
    monkeypatch.setattr(main.settings, "api_role", "sync")
    _configure_sync_peer(session_factory, monkeypatch, remote_node_id)
    monkeypatch.setattr(
        main, "_coordinate_peer_lease", lambda *_args: {"acquired": True}
    )

    with session_factory() as db:
        _, local_sequence = synchronization.node_identity(db)
        old_session = SyncSession(
            id=uuid4(),
            peer_node_id=remote_node_id,
            remote_url="https://peer.example",
            local_sequence=local_sequence,
            remote_sequence=10,
            remote_received_local_sequence=0,
            state="ready",
            summary=json.dumps({"counts": {}, "progress": {"incoming_start": 0}}),
        )
        db.add(old_session)
        db.commit()
        old_session_id = old_session.id

    with TestClient(main.app) as client:
        response = client.post(
            "/api/sync/preview",
            headers={"Authorization": f"Bearer {'c' * 32}"},
            json={"peer_id": "peer"},
        )

    assert response.status_code == 200
    preview = response.json()
    assert preview["id"] != str(old_session_id)
    assert preview["state"] == "seeding"
    with session_factory() as db:
        assert db.get(SyncSession, old_session_id).state == "stale"
        new_session = db.get(SyncSession, UUID(preview["id"]))
        assert (
            json.loads(new_session.summary)["conflict_policy_version"]
            == main._SYNC_CONFLICT_POLICY_VERSION
        )


def test_preview_rejects_peer_with_legacy_catalog_protocol(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    remote_node_id = uuid4()
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    monkeypatch.setattr(
        main,
        "_remote_sync_identity",
        lambda *_args: {
            "node_id": str(remote_node_id),
            "sequence": 10,
            "received_sequence": 0,
        },
    )
    monkeypatch.setattr(main, "init_db", lambda: None)
    monkeypatch.setattr(main, "migrate_flat_previews", lambda *_args: None)
    monkeypatch.setattr(main.settings, "api_role", "sync")
    _configure_sync_peer(session_factory, monkeypatch, remote_node_id)
    headers = {"Authorization": f"Bearer {'c' * 32}"}

    with TestClient(main.app) as client:
        response = client.post(
            "/api/sync/preview",
            headers=headers,
            json={"peer_id": "peer"},
        )

    assert response.status_code == 409
    assert "update both installations" in response.json()["detail"]
    with session_factory() as db:
        assert db.query(SyncSession).count() == 0


def test_preview_rejects_malformed_peer_change_pages(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    remote_node_id = uuid4()
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    monkeypatch.setattr(
        main,
        "_remote_sync_identity",
        lambda *_args: {
            "node_id": str(remote_node_id),
            "sequence": 1,
            "received_sequence": 0,
            "catalog_manifest_protocol": 1,
        },
    )

    def remote_request(_url, _token, path, **_kwargs):
        if path == "/api/sync/seed":
            return {"complete": True, "phase": "complete", "processed": 0, "total": 0}
        assert path == "/api/sync/manifest"
        return {
            "node_id": str(remote_node_id),
            "sequence": 1,
            "total_entities": 1,
            "entries": [{"entity_key": "invalid"}],
            "next_cursor": None,
        }

    monkeypatch.setattr(main, "remote_request", remote_request)
    monkeypatch.setattr(main, "init_db", lambda: None)
    monkeypatch.setattr(main, "migrate_flat_previews", lambda *_args: None)
    monkeypatch.setattr(main.settings, "api_role", "sync")
    _configure_sync_peer(session_factory, monkeypatch, remote_node_id)
    monkeypatch.setattr(
        main, "_coordinate_peer_lease", lambda *_args: {"acquired": True}
    )
    headers = {"Authorization": f"Bearer {'c' * 32}"}

    with TestClient(main.app) as client:
        response = client.post(
            "/api/sync/preview",
            headers=headers,
            json={"peer_id": "peer"},
        )
        assert response.status_code == 200
        session_id = response.json()["id"]
        response = client.post(
            f"/api/sync/{session_id}/preview-step",
            headers=headers,
        )

    assert response.status_code == 502
    assert response.json()["detail"].startswith(
        "Could not fetch peer catalog manifest:"
    )


def test_conflict_review_is_paged_and_choices_are_persisted(
    monkeypatch,
) -> None:
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    monkeypatch.setattr(main, "_require_sync_session_lease", lambda *_args: None)
    session_id = uuid4()
    peer_id = uuid4()
    with session_factory() as db:
        db.add(
            SyncSession(
                id=session_id,
                peer_node_id=peer_id,
                remote_url="https://peer.example",
                local_sequence=1,
                remote_sequence=1,
                remote_received_local_sequence=0,
                state="ready",
                summary=json.dumps(
                    {
                        "counts": {"conflicts_count": 51},
                        "progress": {"incoming_start": 0},
                    }
                ),
            )
        )
        db.add_all(
            SyncSessionChange(
                session_id=session_id,
                direction="conflict",
                entity_key=f"photo:folder/{index}.jpg",
                entity_key_digest=main.entity_key_digest(
                    f"photo:folder/{index}.jpg"
                ),
                sequence=index,
                payload=json.dumps(
                    {
                        "entity_key": f"photo:folder/{index}.jpg",
                        "relative_path": f"folder/{index}.jpg",
                        "entity_type": "photo",
                        "local_sha256": None,
                        "remote_sha256": None,
                    }
                ),
            )
            for index in range(51)
        )
        db.commit()

    first_page = main.sync_conflict_page(
        session_id, after=0, limit=50, _token="shared-secret"
    )
    assert len(first_page.conflicts) == 50
    assert first_page.total == 51
    assert first_page.next_cursor is not None
    second_page = main.sync_conflict_page(
        session_id,
        after=first_page.next_cursor,
        limit=50,
        _token="shared-secret",
    )
    assert len(second_page.conflicts) == 1
    assert second_page.next_cursor is None

    saved = main.save_sync_resolutions(
        session_id,
        SyncResolutionBatch(
            resolutions=[
                SyncResolution(
                    entity_key=first_page.conflicts[0].entity_key,
                    resolution="local",
                ),
                SyncResolution(
                    entity_key=first_page.conflicts[1].entity_key,
                    resolution="remote",
                ),
            ]
        ),
        _token="shared-secret",
    )
    assert saved == {"resolved_count": 2, "conflicts_count": 51}
    refreshed_page = main.sync_conflict_page(
        session_id, after=0, limit=50, _token="shared-secret"
    )
    assert [item.resolution for item in refreshed_page.conflicts[:2]] == [
        "local",
        "remote",
    ]
    engine.dispose()


def test_sync_apply_resumes_after_interrupted_multi_step_request(
    monkeypatch,
) -> None:
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    monkeypatch.setattr(main, "_require_sync_session_lease", lambda *_args: None)
    monkeypatch.setattr(main, "_change_sync_session_lease", lambda *_args: None)
    remote_node_id = uuid4()
    monkeypatch.setattr(
        main,
        "_remote_sync_identity",
        lambda *_args: {
            "node_id": str(remote_node_id),
            "sequence": 26,
            "received_sequence": 0,
        },
    )
    receive_batch_sizes = []

    def remote_request(_url, _token, path, **kwargs):
        assert path == "/api/sync/receive"
        body = kwargs["body"]
        receive_batch_sizes.append(len(body["changes"]))
        return {"received_sequence": body["through_sequence"]}

    monkeypatch.setattr(main, "remote_request", remote_request)
    advance_once = main._apply_catalog_sync_once
    advances = 0

    def interrupt_after_first_batch(session_id, request, token):
        nonlocal advances
        advances += 1
        if advances == 2:
            raise HTTPException(status_code=502, detail="Simulated interruption")
        return advance_once(session_id, request, token)

    monkeypatch.setattr(main, "_apply_catalog_sync_once", interrupt_after_first_batch)
    session_id = uuid4()
    with session_factory() as db:
        db.add(
            SyncSession(
                id=session_id,
                peer_node_id=remote_node_id,
                remote_url="https://peer.example",
                local_sequence=0,
                remote_sequence=26,
                remote_received_local_sequence=0,
                state="ready",
                summary=json.dumps(
                    {
                        "counts": {
                            "incoming_changes": 26,
                            "outgoing_changes": 0,
                            "incoming_photos": 0,
                            "incoming_fingerprints": 0,
                            "incoming_unsupported_files": 0,
                            "incoming_deletions": 26,
                            "conflicts_count": 0,
                        },
                        "progress": {
                            "incoming_start": 0,
                            "incoming_apply_cursor": 0,
                            "assets_apply_cursor": 0,
                            "outgoing_apply_cursor": 0,
                        },
                    }
                ),
            )
        )
        db.add_all(
            SyncSessionChange(
                session_id=session_id,
                direction="incoming",
                entity_key=f"unsupported:removed/{index}.bin",
                entity_key_digest=main.entity_key_digest(
                    f"unsupported:removed/{index}.bin"
                ),
                sequence=index,
                payload=json.dumps(
                    {
                        "sequence": index,
                        "origin_node_id": str(remote_node_id),
                        "origin_sequence": index,
                        "entity_key": f"unsupported:removed/{index}.bin",
                        "entity_type": "unsupported",
                        "payload": None,
                        "version": {str(remote_node_id): index},
                        "deleted": True,
                    }
                ),
            )
            for index in range(1, 27)
        )
        db.commit()

    with pytest.raises(HTTPException) as error:
        main._run_catalog_sync_apply(
            session_id,
            SyncApplyRequest(confirmed=False),
            "shared-secret",
        )
    assert error.value.status_code == 422

    with pytest.raises(HTTPException) as interrupted:
        main._run_catalog_sync_apply(
            session_id,
            SyncApplyRequest(confirmed=True),
            "shared-secret",
        )
    assert interrupted.value.status_code == 502

    monkeypatch.setattr(main, "_apply_catalog_sync_once", advance_once)
    result = main._run_catalog_sync_apply(
        session_id,
        SyncApplyRequest(confirmed=True),
        "shared-secret",
    )
    assert result["status"] == "complete"
    assert receive_batch_sizes == [25, 1]
    with session_factory() as db:
        assert db.query(SyncChange).count() == 26
        completed_session = db.get(SyncSession, session_id)
        assert completed_session is not None
        assert json.loads(completed_session.summary)["completed_at"]
    engine.dispose()


def test_sync_apply_sends_saved_resolved_state_with_outgoing_changes(
    monkeypatch,
) -> None:
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    sender_id = uuid4()
    peer_id = uuid4()
    session_id = uuid4()
    entity_key = "unsupported:media/clip.mov"
    fingerprint_key = "fingerprint:media/clip.mov"
    selected_payload = {
        "relative_path": "media/clip.mov",
        "extension": ".mov",
        "file_size": 100,
        "modified_ns": 10,
    }
    selected_fingerprint = {
        "relative_path": "media/clip.mov",
        "file_size": 400,
        "modified_ns": 10,
        "sha256": "a" * 64,
        "storyboard_fingerprints": '[{"hash":"selected"}]',
    }
    sent_batches = []

    def remote_request(_url, _token, path, **kwargs):
        assert path == "/api/sync/receive"
        sent_batches.append(kwargs["body"])
        return {"received_sequence": kwargs["body"]["through_sequence"]}

    monkeypatch.setattr(main, "remote_request", remote_request)
    monkeypatch.setattr(main, "_send_outgoing_previews", lambda *_args: None)

    with session_factory() as db:
        db.add(SyncNode(id=1, node_id=sender_id, sequence=0))
        db.add(SyncPeerState(node_id=peer_id, received_sequence=0, sent_sequence=0))
        synchronization.record_change(
            db,
            entity_type="unsupported",
            entity_key=entity_key,
            payload={**selected_payload, "file_size": 200},
            version={str(sender_id): 1},
            origin_node_id=sender_id,
            origin_sequence=1,
        )
        synchronization.record_change(
            db,
            entity_type="fingerprint",
            entity_key=fingerprint_key,
            payload={**selected_fingerprint, "storyboard_fingerprints": '[{"hash":"old"}]'},
            version={str(sender_id): 1},
            origin_node_id=sender_id,
            origin_sequence=2,
        )
        state = db.get(SyncEntityState, entity_key)
        assert state is not None
        state.payload = json.dumps(selected_payload)
        state.version = json.dumps({str(sender_id): 2, str(peer_id): 1})
        fingerprint_state = db.get(SyncEntityState, fingerprint_key)
        assert fingerprint_state is not None
        fingerprint_state.payload = json.dumps(selected_fingerprint)
        fingerprint_state.version = json.dumps(
            {str(sender_id): 2, str(peer_id): 1}
        )
        db.add(
            SyncSession(
                id=session_id,
                peer_node_id=peer_id,
                remote_url="https://peer.example",
                local_sequence=2,
                remote_sequence=0,
                remote_received_local_sequence=0,
                outgoing_through_sequence=2,
                state="applying_outgoing",
                summary=json.dumps(
                    {
                        "counts": {
                            "incoming_changes": 0,
                            "outgoing_changes": 2,
                            "incoming_photos": 0,
                            "incoming_fingerprints": 0,
                            "incoming_unsupported_files": 0,
                            "incoming_deletions": 0,
                            "conflicts_count": 2,
                        },
                        "progress": {
                            "incoming_start": 0,
                            "outgoing_apply_cursor": 0,
                            "outgoing_apply_processed": 0,
                            "outgoing_apply_total": 2,
                            "assets_apply_cursor": 0,
                            "assets_apply_processed": 0,
                            "assets_apply_total": 0,
                        },
                    }
                ),
            )
        )
        digests = {
            key: main.entity_key_digest(key)
            for key in (entity_key, fingerprint_key)
        }
        db.add_all(
            SyncSessionChange(
                session_id=session_id,
                direction=direction,
                entity_key=key,
                entity_key_digest=digests[key],
                sequence=sequence,
                payload=json.dumps(
                    {"entity_key": key}
                    if direction == "conflict"
                    else {"resolution": "remote"}
                ),
            )
            for key, sequence in ((entity_key, 1), (fingerprint_key, 2))
            for direction in ("conflict", "resolution")
        )
        db.commit()

    result = main._apply_catalog_sync_once(
        session_id,
        SyncApplyRequest(confirmed=True),
        "shared-secret",
    )

    assert result["status"] == "complete"
    assert len(sent_batches) == 1
    assert sent_batches[0]["resolved_states"] == [
        {
            "entity_key": entity_key,
            "entity_type": "unsupported",
            "payload": selected_payload,
            "version": {str(sender_id): 2, str(peer_id): 1},
            "deleted": False,
        }
    ]
    engine.dispose()


def test_sync_apply_splits_preview_archives_under_request_limit(monkeypatch) -> None:
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    photo_ids = [uuid4() for _ in range(3)]
    changes = [
        {
            "entity_type": "photo",
            "deleted": False,
            "payload": {
                "photo_id": str(photo_id),
                "relative_path": f"media/photo-{index}.jpg",
            },
        }
        for index, photo_id in enumerate(photo_ids)
    ]
    sent_sizes = []
    sent_photo_ids = []

    monkeypatch.setattr(
        main,
        "build_preview_archive",
        lambda _db, ids: b"x" * (400_000 * len(ids)),
    )

    def capture_request(_url, _token, path, **kwargs):
        sent_sizes.append(len(kwargs["body"]))
        sent_photo_ids.extend(
            json.loads(parse_qs(urlsplit(path).query)["mapping"][0])
        )

    monkeypatch.setattr(main, "remote_request_bytes", capture_request)
    main._send_outgoing_previews(
        "https://peer.example", "peer-token", changes, uuid4()
    )

    assert sent_sizes == [400_000, 400_000, 400_000]
    assert set(sent_photo_ids) == {str(photo_id) for photo_id in photo_ids}

    monkeypatch.setattr(
        main,
        "build_preview_archive",
        lambda *_args: b"x" * (main._SYNC_PREVIEW_ARCHIVE_REQUEST_MAX_BYTES + 1),
    )
    with pytest.raises(RuntimeError, match="single photo preview archive"):
        main._send_outgoing_previews(
            "https://peer.example", "peer-token", changes[:1], uuid4()
        )
    assert len(sent_sizes) == 3
    engine.dispose()


def test_sync_identity_requires_a_configured_peer_token(monkeypatch) -> None:
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    monkeypatch.setattr(main, "init_db", lambda: None)
    monkeypatch.setattr(main, "migrate_flat_previews", lambda *_args: None)
    monkeypatch.setattr(main.settings, "api_role", "sync")
    _configure_sync_peer(session_factory, monkeypatch, uuid4(), trusted=False)
    requester_node_id = uuid4()

    with TestClient(main.app) as client:
        assert client.get("/api/sync/identity").status_code == 401
        response = client.get(
            f"/api/sync/identity?requester_node_id={requester_node_id}",
            headers={
                "Authorization": f"Bearer {'p' * 32}",
                "X-Sync-Node-ID": str(requester_node_id),
            },
        )

    assert response.status_code == 200
    assert "node_id" in response.json()
    assert response.json()["catalog_manifest_protocol"] == 1
    engine.dispose()


def test_sync_manifest_is_bounded_and_requires_a_stable_snapshot(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    local_node_id = uuid4()
    with session_factory() as db:
        db.add(SyncNode(id=1, node_id=local_node_id, sequence=3))
        db.add_all(
            [
                SyncEntityState(
                    entity_key=f"photo:{name}.jpg",
                    entity_type="photo",
                    payload=json.dumps({"file_size": index}),
                    version=json.dumps({str(local_node_id): 1}),
                    deleted=False,
                    last_sequence=index,
                )
                for index, name in enumerate(("a", "b"), start=1)
            ]
        )
        db.add_all(
            [
                SyncChange(
                    sequence=index,
                    origin_node_id=local_node_id,
                    origin_sequence=index,
                    entity_key=f"photo:{name}.jpg",
                    entity_type="photo",
                    payload=json.dumps({"file_size": index}),
                    version=json.dumps({str(local_node_id): 1}),
                    deleted=False,
                )
                for index, name in enumerate(("a", "b"), start=1)
            ]
        )
        db.commit()

    monkeypatch.setattr(main, "SessionLocal", session_factory)
    first = main.sync_manifest(
        SyncManifestRequest(snapshot_sequence=3, limit=1),
        sync_catalog_protocol=1,
        _token="configured-token",
    )
    assert len(first.entries) == 1
    assert first.entries[0].entity_key == "photo:a.jpg"
    assert first.entries[0].content_digest == synchronization.content_digest(
        {
            "entity_type": "photo",
            "payload": {"file_size": 1},
        }
    )
    assert first.next_cursor == "photo:a.jpg"
    snapshot = main.sync_states(
        SyncStateLookupRequest(
            snapshot_sequence=3, entity_keys=["photo:a.jpg"]
        ),
        sync_catalog_protocol=1,
        _token="configured-token",
    )
    assert snapshot.states[0].origin_node_id == local_node_id
    assert snapshot.states[0].origin_sequence == 1

    second = main.sync_manifest(
        SyncManifestRequest(
            snapshot_sequence=3, after_key=first.next_cursor, limit=1
        ),
        sync_catalog_protocol=1,
        _token="configured-token",
    )
    assert [entry.entity_key for entry in second.entries] == ["photo:b.jpg"]
    assert second.next_cursor is None

    with pytest.raises(HTTPException) as error:
        main.sync_manifest(
            SyncManifestRequest(snapshot_sequence=2),
            sync_catalog_protocol=1,
            _token="configured-token",
        )
    assert "catalog changed" in error.value.detail


def test_manifest_reconciliation_merges_shared_state_and_sends_only_additions(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    local_node_id = uuid4()
    remote_node_id = uuid4()
    shared_key = "photo:shared.jpg"
    added_key = "unsupported:added.dat"
    shared_payload = {"file_name": "shared.jpg", "file_size": 10}
    added_payload = {
        "relative_path": "added.dat",
        "extension": ".dat",
        "file_size": 4,
        "modified_ns": 10,
    }
    with session_factory() as db:
        db.add(SyncNode(id=1, node_id=local_node_id, sequence=2))
        for sequence, key, entity_type, payload in (
            (1, shared_key, "photo", shared_payload),
            (2, added_key, "unsupported", added_payload),
        ):
            version = {str(local_node_id): 1}
            db.add(
                SyncEntityState(
                    entity_key=key,
                    entity_type=entity_type,
                    payload=json.dumps(payload),
                    version=json.dumps(version),
                    deleted=False,
                    last_sequence=sequence,
                )
            )
            db.add(
                SyncChange(
                    sequence=sequence,
                    origin_node_id=local_node_id,
                    origin_sequence=sequence,
                    entity_key=key,
                    entity_type=entity_type,
                    payload=json.dumps(payload),
                    version=json.dumps(version),
                    deleted=False,
                )
            )
        db.commit()

    remote_sequence = 1
    remote_received_sequence = 0
    remote_catalog = {
        shared_key: {
            "entity_key": shared_key,
            "entity_type": "photo",
            "payload": shared_payload,
            "version": {str(remote_node_id): 1},
            "deleted": False,
            "sequence": 1,
            "origin_node_id": str(remote_node_id),
            "origin_sequence": 1,
        }
    }
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    monkeypatch.setattr(
        main,
        "_remote_sync_identity",
        lambda *_args: {
            "node_id": str(remote_node_id),
            "sequence": remote_sequence,
            "received_sequence": remote_received_sequence,
            "catalog_manifest_protocol": 1,
        },
    )

    def remote_request(_url, _token, path, **kwargs):
        nonlocal remote_sequence, remote_received_sequence
        if path == "/api/sync/seed":
            return {"complete": True, "phase": "complete", "processed": 0, "total": 0}
        body = kwargs.get("body", {})
        if path == "/api/sync/manifest":
            entries = []
            for state in sorted(
                remote_catalog.values(), key=lambda item: item["entity_key"]
            ):
                if body["after_key"] is not None and state["entity_key"] <= body["after_key"]:
                    continue
                entries.append(
                    {
                        "entity_key": state["entity_key"],
                        "entity_type": state["entity_type"],
                        "content_digest": synchronization.content_digest(state),
                        "version": state["version"],
                        "deleted": state["deleted"],
                        "last_sequence": state["sequence"],
                    }
                )
            limit = body["limit"]
            page_entries = entries[:limit]
            return {
                "node_id": str(remote_node_id),
                "sequence": remote_sequence,
                "total_entities": len(remote_catalog),
                "entries": page_entries,
                "next_cursor": (
                    page_entries[-1]["entity_key"]
                    if len(entries) > limit
                    else None
                ),
            }
        if path == "/api/sync/states":
            raise AssertionError("Equivalent shared state should not be fetched")
        if path == "/api/sync/reconcile/apply":
            assert body["expected_sequence"] == remote_sequence
            assert len(body["states"]) == 1
            assert body["states"][0]["entity_key"] == added_key
            assert len(body["merges"]) == 1
            assert body["merges"][0]["entity_key"] == shared_key
            for merge in body["merges"]:
                remote_catalog[merge["entity_key"]]["version"] = merge["version"]
            for state in body["states"]:
                remote_sequence += 1
                remote_catalog[state["entity_key"]] = {
                    **state,
                    "sequence": remote_sequence,
                }
            return {
                "node_sequence": remote_sequence,
                "applied_states": len(body["states"]),
                "applied_merges": len(body["merges"]),
            }
        if path == "/api/sync/reconcile/complete":
            assert body["expected_sequence"] == remote_sequence
            remote_received_sequence = body["sender_sequence"]
            return {
                "node_sequence": remote_sequence,
                "received_sequence": remote_received_sequence,
            }
        raise AssertionError(f"Unexpected sync request: {path}")

    monkeypatch.setattr(main, "remote_request", remote_request)
    monkeypatch.setattr(main, "_require_sync_session_lease", lambda *_args: None)
    monkeypatch.setattr(main, "_change_sync_session_lease", lambda *_args: None)
    monkeypatch.setattr(
        main, "_coordinate_peer_lease", lambda *_args: {"acquired": True}
    )
    monkeypatch.setattr(main, "init_db", lambda: None)
    monkeypatch.setattr(main, "migrate_flat_previews", lambda *_args: None)
    monkeypatch.setattr(main.settings, "api_role", "sync")
    _configure_sync_peer(session_factory, monkeypatch, remote_node_id)
    headers = {"Authorization": f"Bearer {'c' * 32}"}

    with TestClient(main.app) as client:
        preview = client.post(
            "/api/sync/preview",
            headers=headers,
            json={"peer_id": "peer"},
        ).json()
        for _ in range(10):
            if preview["state"] == "ready":
                break
            response = client.post(
                f"/api/sync/{preview['id']}/preview-step",
                headers=headers,
            )
            assert response.status_code == 200
            preview = response.json()
        assert preview["state"] == "ready"
        assert preview["incoming_changes"] == 0
        assert preview["outgoing_changes"] == 1
        assert preview["conflicts_count"] == 0

        response = client.post(
            f"/api/sync/{preview['id']}/apply",
            headers=headers,
            json={"confirmed": True},
        )
        assert response.status_code == 200, response.text
        for _ in range(5):
            assert response.status_code == 200, response.text
            if response.json()["status"] == "complete":
                break
            response = client.post(
                f"/api/sync/{preview['id']}/apply",
                headers=headers,
                json={"confirmed": True},
            )
        assert response.status_code == 200
        assert response.json()["status"] == "complete"

        second_preview = client.post(
            "/api/sync/preview",
            headers=headers,
            json={"peer_id": "peer"},
        ).json()
        for _ in range(10):
            if second_preview["state"] == "ready":
                break
            response = client.post(
                f"/api/sync/{second_preview['id']}/preview-step",
                headers=headers,
            )
            assert response.status_code == 200
            second_preview = response.json()
        assert second_preview["state"] == "ready"
        assert second_preview["incoming_changes"] == 0
        assert second_preview["outgoing_changes"] == 0
        assert second_preview["conflicts_count"] == 0

    with session_factory() as db:
        shared_state = db.get(SyncEntityState, shared_key)
        assert shared_state is not None
        assert json.loads(shared_state.version) == {
            str(local_node_id): 1,
            str(remote_node_id): 1,
        }
        peer = db.get(SyncPeerState, remote_node_id)
        assert peer is not None
        assert peer.received_sequence == remote_sequence
        assert peer.sent_sequence == 2


def test_manifest_apply_imports_photos_before_fingerprints(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    local_node_id = uuid4()
    remote_node_id = uuid4()
    _configure_sync_peer(session_factory, monkeypatch, remote_node_id)
    class FakeRedis:
        def __init__(self):
            self.values = {}

        def get(self, key):
            return self.values.get(key)

        def set(self, key, value, ex=None, nx=False):
            if nx and key in self.values:
                return False
            self.values[key] = value
            return True

    monkeypatch.setattr(main, "control_redis", FakeRedis())
    photo_key = "photo:album/example.jpg"
    fingerprint_key = "fingerprint:album/example.jpg"
    photo_path = str(tmp_path / "album/example.jpg")
    photo_payload = {
        "photo_id": str(uuid4()),
        "relative_path": "album/example.jpg",
        "file_name": "example.jpg",
        "file_size": 1024,
        "modified_at": None,
        "is_video": False,
        "video_duration_seconds": None,
        "video_codec": None,
        "video_frame_count": 0,
        "captured_at": None,
        "camera_make": None,
        "camera_model": None,
        "lens_model": None,
        "width": 800,
        "height": 600,
        "latitude": None,
        "longitude": None,
    }
    fingerprint_payload = {
        "relative_path": "album/example.jpg",
        "file_size": 1024,
        "modified_ns": 1,
        "sha256": "a" * 64,
        "visual_hash": None,
        "visual_color_hash": None,
        "visual_region_hashes": None,
        "storyboard_fingerprints": None,
    }
    version = {str(remote_node_id): 1}
    session_id = uuid4()
    fingerprint_change = {
        "sequence": 1,
        "origin_node_id": str(remote_node_id),
        "origin_sequence": 1,
        "entity_key": fingerprint_key,
        "entity_type": "fingerprint",
        "payload": fingerprint_payload,
        "version": version,
        "deleted": False,
    }
    photo_change = {
        "sequence": 2,
        "origin_node_id": str(remote_node_id),
        "origin_sequence": 2,
        "entity_key": photo_key,
        "entity_type": "photo",
        "payload": photo_payload,
        "version": version,
        "deleted": False,
    }
    with session_factory() as db:
        db.add(SyncNode(id=1, node_id=local_node_id, sequence=0))
        db.add(
            SyncSession(
                id=session_id,
                peer_node_id=remote_node_id,
                remote_url="https://peer.example",
                local_sequence=0,
                remote_sequence=2,
                remote_received_local_sequence=0,
                state="applying_incoming",
                summary=json.dumps(
                    {
                        "catalog_manifest_protocol": 1,
                        "counts": {"incoming_changes": 2, "conflicts_count": 0},
                        "progress": {
                            "incoming_apply_cursor": 0,
                            "incoming_photo_cursor": 0,
                            "incoming_apply_processed": 0,
                            "incoming_apply_total": 2,
                            "merge_apply_cursor": 0,
                            "merge_apply_processed": 0,
                            "merge_apply_total": 0,
                            "local_expected_sequence": 0,
                            "remote_expected_sequence": 2,
                        },
                    }
                ),
            )
        )
        db.add_all(
            [
                SyncSessionChange(
                    session_id=session_id,
                    direction="incoming",
                    entity_key=fingerprint_key,
                    entity_key_digest=main.entity_key_digest(fingerprint_key),
                    sequence=1,
                    payload=json.dumps(fingerprint_change),
                ),
                SyncSessionChange(
                    session_id=session_id,
                    direction="incoming",
                    entity_key=photo_key,
                    entity_key_digest=main.entity_key_digest(photo_key),
                    sequence=2,
                    payload=json.dumps(photo_change),
                ),
            ]
        )
        db.commit()

    monkeypatch.setattr(main, "SessionLocal", session_factory)
    with session_factory() as db:
        sync_session = db.get(SyncSession, session_id)
        assert sync_session is not None
        data = main._sync_session_data(sync_session)
        first = main._apply_manifest_catalog_sync_once(
            db, sync_session, data, "shared-secret"
        )
        photo = db.scalar(select(Photo).where(Photo.file_path == photo_path))
        assert photo is not None
        assert photo.sync_verification_peer_id == "peer"
        assert db.get(PhotoFingerprint, photo.id) is None
        assert first["processed"] == 1

        data = main._sync_session_data(sync_session)
        second = main._apply_manifest_catalog_sync_once(
            db, sync_session, data, "shared-secret"
        )
        photo = db.scalar(select(Photo).where(Photo.file_path == photo_path))
        assert photo is not None
        assert db.get(PhotoFingerprint, photo.id) is not None
        assert second["processed"] == 2


def test_manifest_outgoing_applies_photos_before_fingerprints(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    local_node_id = uuid4()
    remote_node_id = uuid4()
    session_id = uuid4()
    keys = [
        (f"fingerprint:album/{index}.jpg", "fingerprint")
        for index in range(25)
    ]
    photo_key = "photo:album/0.jpg"
    keys.append((photo_key, "photo"))
    sent_batches: list[list[str]] = []
    remote_sequence = 100

    def remote_request(_url, _token, path, **kwargs):
        nonlocal remote_sequence
        assert path == "/api/sync/reconcile/apply"
        body = kwargs["body"]
        assert body["expected_sequence"] == remote_sequence
        sent_batches.append([state["entity_type"] for state in body["states"]])
        remote_sequence += len(body["states"])
        return {
            "node_sequence": remote_sequence,
            "applied_states": len(body["states"]),
            "applied_merges": len(body["merges"]),
        }

    monkeypatch.setattr(main, "SessionLocal", session_factory)
    monkeypatch.setattr(main, "remote_request", remote_request)
    monkeypatch.setattr(main, "_send_outgoing_previews", lambda *_args: None)
    with session_factory() as db:
        db.add(SyncNode(id=1, node_id=local_node_id, sequence=26))
        db.add(
            SyncSession(
                id=session_id,
                peer_node_id=remote_node_id,
                remote_url="https://peer.example",
                local_sequence=26,
                remote_sequence=100,
                remote_received_local_sequence=0,
                state="applying_outgoing",
                summary=json.dumps(
                    {
                        "catalog_manifest_protocol": 1,
                        "counts": {"outgoing_changes": 26, "conflicts_count": 0},
                        "progress": {
                            "local_expected_sequence": 26,
                            "remote_expected_sequence": 100,
                            "outgoing_apply_cursor": 0,
                            "outgoing_photo_cursor": 0,
                            "outgoing_merge_cursor": 0,
                            "outgoing_apply_processed": 0,
                        },
                    }
                ),
            )
        )
        for sequence, (entity_key, entity_type) in enumerate(keys, start=1):
            relative_path = entity_key.split(":", 1)[1]
            payload = (
                {
                    "relative_path": relative_path,
                    "file_size": 1024,
                    "modified_ns": 1,
                    "sha256": "a" * 64,
                }
                if entity_type == "fingerprint"
                else {
                    "relative_path": relative_path,
                    "file_name": "0.jpg",
                    "file_size": 1024,
                    "is_video": False,
                }
            )
            db.add(
                SyncEntityState(
                    entity_key=entity_key,
                    entity_type=entity_type,
                    payload=json.dumps(payload),
                    version=json.dumps({str(local_node_id): 1}),
                    deleted=False,
                    last_sequence=sequence,
                )
            )
            db.add(
                SyncChange(
                    sequence=sequence,
                    origin_node_id=local_node_id,
                    origin_sequence=sequence,
                    entity_key=entity_key,
                    entity_type=entity_type,
                    payload=json.dumps(payload),
                    version=json.dumps({str(local_node_id): 1}),
                    deleted=False,
                )
            )
            db.add(
                SyncSessionChange(
                    session_id=session_id,
                    direction="outgoing",
                    entity_key=entity_key,
                    entity_key_digest=main.entity_key_digest(entity_key),
                    sequence=sequence,
                    payload="{}",
                )
            )
        db.commit()

    with session_factory() as db:
        sync_session = db.get(SyncSession, session_id)
        assert sync_session is not None
        data = main._sync_session_data(sync_session)
        main._apply_manifest_catalog_sync_once(
            db, sync_session, data, "shared-secret"
        )
        data = main._sync_session_data(sync_session)
        main._apply_manifest_catalog_sync_once(
            db, sync_session, data, "shared-secret"
        )

    assert sent_batches[0] == ["photo"]
    assert sent_batches[1] == ["fingerprint"] * 25


def test_sync_state_batches_are_idempotent_and_commit_peer_baselines(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    local_node_id = uuid4()
    sender_node_id = uuid4()
    _configure_sync_peer(session_factory, monkeypatch, sender_node_id)
    sync_token = main.settings.sync_peers[0].token.get_secret_value()
    shared_key = "photo:shared.jpg"
    shared_payload = {"file_name": "shared.jpg", "file_size": 10}
    shared_version = {str(local_node_id): 1}
    with session_factory() as db:
        db.add(SyncNode(id=1, node_id=local_node_id, sequence=1))
        db.add(
            SyncEntityState(
                entity_key=shared_key,
                entity_type="photo",
                payload=json.dumps(shared_payload),
                version=json.dumps(shared_version),
                deleted=False,
                last_sequence=1,
            )
        )
        db.add(
            SyncChange(
                sequence=1,
                origin_node_id=local_node_id,
                origin_sequence=1,
                entity_key=shared_key,
                entity_type="photo",
                payload=json.dumps(shared_payload),
                version=json.dumps(shared_version),
                deleted=False,
            )
        )
        db.commit()
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    new_key = "photo:removed.jpg"
    batch = SyncStateApplyBatch(
        sender_node_id=sender_node_id,
        session_id=uuid4(),
        batch_id="batch-1",
        expected_sequence=1,
        states=[
            SyncStateSnapshot(
                entity_key=new_key,
                entity_type="photo",
                payload=None,
                version={str(sender_node_id): 2},
                deleted=True,
                sequence=1,
                origin_node_id=sender_node_id,
                origin_sequence=2,
            )
        ],
        merges=[
            SyncVersionMerge(
                entity_key=shared_key,
                content_digest=synchronization.content_digest(
                    {
                        "entity_type": "photo",
                        "payload": shared_payload,
                    }
                ),
                deleted=False,
                version={
                    str(local_node_id): 1,
                    str(sender_node_id): 1,
                },
            )
        ],
    )

    first = main.apply_sync_state_batch(
        batch,
        sender_node_id,
        sync_catalog_protocol=1,
        _token=sync_token,
    )
    replay = main.apply_sync_state_batch(
        batch,
        sender_node_id,
        sync_catalog_protocol=1,
        _token=sync_token,
    )
    assert first == replay
    assert first == {
        "node_sequence": 2,
        "applied_states": 1,
        "applied_merges": 1,
    }

    completed = main.complete_sync_reconciliation(
        SyncBaselineCommitRequest(
            sender_node_id=sender_node_id,
            session_id=batch.session_id,
            sender_sequence=3,
            expected_sequence=2,
        ),
        sender_node_id,
        sync_catalog_protocol=1,
        _token="configured-token",
    )
    assert completed == {"node_sequence": 2, "received_sequence": 3}
    with session_factory() as db:
        shared = db.get(SyncEntityState, shared_key)
        assert shared is not None
        assert json.loads(shared.version) == {
            str(local_node_id): 1,
            str(sender_node_id): 1,
        }
        tombstone = db.get(SyncEntityState, new_key)
        assert tombstone is not None and tombstone.deleted
        peer = db.get(SyncPeerState, sender_node_id)
        assert peer is not None
        assert (peer.received_sequence, peer.sent_sequence) == (3, 2)
        assert db.scalars(
            select(AppSetting).where(AppSetting.key.like("sync_reconcile_ack:%"))
        ).all() == []


def test_peer_trust_requires_a_matching_authenticated_sender_identity(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    sender_node_id = uuid4()
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    monkeypatch.setattr(main, "init_db", lambda: None)
    monkeypatch.setattr(main, "migrate_flat_previews", lambda *_args: None)
    monkeypatch.setattr(main.settings, "api_role", "sync")
    _configure_sync_peer(
        session_factory, monkeypatch, sender_node_id, trusted=False
    )
    monkeypatch.setattr(
        main,
        "_remote_sync_identity",
        lambda *_args: {"node_id": str(uuid4()), "sequence": 0, "received_sequence": 0},
    )
    headers = {
        "Authorization": f"Bearer {'p' * 32}",
        "X-Sync-Node-ID": str(sender_node_id),
    }

    with TestClient(main.app) as client:
        mismatched = client.post(
            "/api/sync/peer-trust",
            headers=headers,
            json={"node_id": str(sender_node_id)},
        )
        assert mismatched.status_code == 401

        monkeypatch.setattr(
            main,
            "_remote_sync_identity",
            lambda *_args: {
                "node_id": str(sender_node_id),
                "sequence": 0,
                "received_sequence": 0,
            },
        )
        accepted = client.post(
            "/api/sync/peer-trust",
            headers=headers,
            json={"node_id": str(sender_node_id)},
        )
        assert accepted.status_code == 200

    with session_factory() as db:
        trusted = db.get(SyncTrustedPeer, "peer")
        assert trusted is not None and trusted.node_id == sender_node_id


def test_api_roles_isolate_sync_routes(monkeypatch) -> None:
    monkeypatch.setattr(main.settings, "sync_peers", [])
    monkeypatch.setattr(main.settings, "sync_control_token", None)
    with monkeypatch.context() as patch:
        patch.setattr(main.settings, "api_role", "standard")
        patch.setattr(main, "init_db", lambda: None)
        patch.setattr(main, "migrate_flat_previews", lambda *_args: None)
        with TestClient(main.app) as client:
            assert client.get("/api/health").status_code == 200
            assert client.get("/api/sync/identity").status_code == 404

    with monkeypatch.context() as patch:
        patch.setattr(main.settings, "api_role", "sync")
        with TestClient(main.app) as client:
            assert client.get("/api/health").status_code == 200
            assert client.get("/api/settings/exclusions").status_code == 404
            assert client.get("/api/sync/identity").status_code == 503


def test_sync_peer_lease_is_exclusive_and_can_expire_without_rowcount(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    local_node_id = uuid4()
    peer_node_id = uuid4()
    first_session_id = uuid4()
    competing_session_id = uuid4()

    with session_factory() as db:
        execute = db.execute

        class ResultWithoutRowcount:
            rowcount = -1

            def __init__(self, result):
                self.result = result

            def scalar_one_or_none(self):
                return self.result.scalar_one_or_none()

        def execute_with_unavailable_rowcount(*args, **kwargs):
            result = execute(*args, **kwargs)
            if getattr(args[0], "is_insert", False):
                return ResultWithoutRowcount(result)
            return result

        monkeypatch.setattr(db, "execute", execute_with_unavailable_rowcount)
        assert main._claim_local_peer_lease(
            db, peer_node_id, local_node_id, first_session_id
        )
        assert not main._claim_local_peer_lease(
            db, peer_node_id, local_node_id, competing_session_id
        )
        assert main._local_peer_lease_status(db, peer_node_id)["session_id"] == str(
            first_session_id
        )

        lease = db.get(SyncPeerLease, peer_node_id)
        assert lease is not None
        lease.lease_until = datetime.now(timezone.utc) - timedelta(seconds=1)
        db.commit()

        assert main._claim_local_peer_lease(
            db, peer_node_id, local_node_id, competing_session_id
        )
        assert main._local_peer_lease_status(db, peer_node_id)["session_id"] == str(
            competing_session_id
        )


def test_old_sync_session_cleanup_keeps_completed_result(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    session_id = uuid4()
    with session_factory() as db:
        db.add(
            SyncSession(
                id=session_id,
                peer_node_id=uuid4(),
                remote_url="https://peer.example",
                local_sequence=1,
                remote_sequence=1,
                state="complete",
                created_at=datetime.now(timezone.utc) - timedelta(days=40),
                summary=json.dumps(
                    {
                        "counts": {"incoming_changes": 1},
                        "completed_at": "2025-01-01T00:00:00+00:00",
                    }
                ),
            )
        )
        db.add(
            SyncSessionChange(
                session_id=session_id,
                direction="incoming",
                sequence=1,
                payload="{}",
            )
        )
        db.commit()

        main._purge_old_sync_sessions(db)
        db.commit()

        completed = db.get(SyncSession, session_id)
        assert completed is not None
        assert json.loads(completed.summary)["completed_at"]
        assert (
            db.query(SyncSessionChange)
            .filter(SyncSessionChange.session_id == session_id)
            .count()
            == 0
        )

    with pytest.raises(HTTPException) as inactive:
        main._require_sync_session_lease(session_id)
    assert inactive.value.status_code == 409


def test_active_sync_session_remains_visible_and_cancelable_after_url_change(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    remote_node_id = UUID(int=(1 << 128) - 1)
    session_id = uuid4()
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    monkeypatch.setattr(
        main,
        "_remote_sync_identity",
        lambda *_args: {"node_id": str(remote_node_id)},
    )
    monkeypatch.setattr(main, "init_db", lambda: None)
    monkeypatch.setattr(main, "migrate_flat_previews", lambda *_args: None)
    monkeypatch.setattr(main.settings, "api_role", "sync")
    _configure_sync_peer(session_factory, monkeypatch, remote_node_id)
    monkeypatch.setattr(
        main, "_coordinate_peer_lease", lambda *_args: {"acquired": True}
    )
    headers = {"Authorization": f"Bearer {'c' * 32}"}

    with session_factory() as db:
        db.add(
            SyncSession(
                id=session_id,
                peer_node_id=remote_node_id,
                remote_url="http://peer.example:8000",
                local_sequence=1,
                remote_sequence=1,
                state="ready",
                summary=json.dumps(
                    {
                        "counts": {
                            "incoming_changes": 0,
                            "outgoing_changes": 2,
                        },
                        "progress": {},
                    }
                ),
            )
        )
        db.commit()

    with TestClient(main.app) as client:
        status_response = client.get(
            "/api/sync/peers/peer/status",
            headers=headers,
        )
        assert status_response.status_code == 200
        assert status_response.json()["active_session"]["id"] == str(session_id)

        cancel_response = client.post(
            f"/api/sync/{session_id}/cancel",
            headers=headers,
        )
        assert cancel_response.status_code == 200
        assert cancel_response.json() == {"status": "cancelled"}

    with session_factory() as db:
        assert db.get(SyncSession, session_id).state == "cancelled"


def test_received_photo_import_is_idempotent_and_stays_unverified(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    sender_id = uuid4()
    _configure_sync_peer(session_factory, monkeypatch, sender_id)
    first_peer = main.settings.sync_peers[0]
    first_token = first_peer.token.get_secret_value()

    class FakeRedis:
        values = {}

        def get(self, key):
            return self.values.get(key)

        def set(self, key, value, ex=None, nx=False):
            if nx and key in self.values:
                return False
            self.values[key] = value
            return True

    monkeypatch.setattr(main, "control_redis", FakeRedis())
    photo_id = uuid4()
    photo_change = {
        "sequence": 1,
        "origin_node_id": str(sender_id),
        "origin_sequence": 1,
        "entity_key": "photo:album/photo.jpg",
        "entity_type": "photo",
        "payload": {
            "photo_id": str(photo_id),
            "relative_path": "album/photo.jpg",
            "file_name": "photo.jpg",
            "file_size": 1024,
            "modified_at": None,
            "is_video": False,
            "video_duration_seconds": None,
            "video_codec": None,
            "video_frame_count": 0,
            "captured_at": None,
            "camera_make": None,
            "camera_model": None,
            "lens_model": None,
            "width": 800,
            "height": 600,
            "latitude": None,
            "longitude": None,
        },
        "version": {str(sender_id): 1},
        "deleted": False,
    }

    batch = SyncChangeBatch(
        sender_node_id=sender_id,
        through_sequence=1,
        changes=[photo_change],
    )
    with pytest.raises(HTTPException) as mismatch:
        main.receive_sync_changes(
            batch, sync_requester_node_id=uuid4(), _token=first_token
        )
    assert mismatch.value.status_code == 401
    with pytest.raises(HTTPException) as legacy:
        main.receive_sync_changes(
            batch, sync_requester_node_id=sender_id, _token=first_token
        )
    assert legacy.value.status_code == 409
    first_result = main.receive_sync_changes(
        batch,
        sync_requester_node_id=sender_id,
        sync_catalog_protocol=synchronization.SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION,
        _token=first_token,
    )
    assert "album" in main.get_source_inventory_stale_folders(
        main.control_redis
    )
    repeated_result = main.receive_sync_changes(
        batch,
        sync_requester_node_id=sender_id,
        sync_catalog_protocol=synchronization.SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION,
        _token=first_token,
    )

    with session_factory() as db:
        photo = db.scalar(
            select(Photo).where(
                Photo.file_path == str(tmp_path / "album/photo.jpg")
            )
        )
        changes = db.scalars(select(SyncChange)).all()

        assert first_result == repeated_result
        assert photo is not None
        assert photo.availability == "available"
        assert photo.sync_verification_pending is True
        assert photo.sync_verification_peer_id == "peer"
        assert len(changes) == 1
        assert db.get(SyncEntityState, "photo:album/photo.jpg").deleted is False

    second_sender_id = uuid4()
    second_peer = SyncPeerConfig(
        id="peer-two",
        name="Peer Two",
        origin="https://peer-two.example",
        token="q" * 32,
    )
    monkeypatch.setattr(
        main.settings, "sync_peers", [first_peer, second_peer]
    )
    with session_factory() as db:
        db.add(
            SyncTrustedPeer(
                peer_id=second_peer.id,
                remote_url=second_peer.origin,
                node_id=second_sender_id,
            )
        )
        db.commit()
    second_change = {
        **photo_change,
        "sequence": 1,
        "origin_node_id": str(second_sender_id),
        "origin_sequence": 1,
        "payload": {**photo_change["payload"], "camera_model": "Updated remotely"},
        "version": {
            str(sender_id): 1,
            str(second_sender_id): 1,
        },
    }
    main.receive_sync_changes(
        SyncChangeBatch(
            sender_node_id=second_sender_id,
            through_sequence=1,
            changes=[second_change],
        ),
        sync_requester_node_id=second_sender_id,
        sync_catalog_protocol=synchronization.SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION,
        _token=second_peer.token.get_secret_value(),
    )
    with session_factory() as db:
        photo = db.scalar(
            select(Photo).where(
                Photo.file_path == str(tmp_path / "album/photo.jpg")
            )
        )
        assert photo is not None
        assert photo.camera_model == "Updated remotely"
        assert photo.sync_verification_peer_id == "peer-two"
        assert photo.sync_verification_pending is True

    tombstone = {
        **second_change,
        "sequence": 2,
        "origin_sequence": 2,
        "payload": None,
        "version": {
            str(sender_id): 1,
            str(second_sender_id): 2,
        },
        "deleted": True,
    }
    main.receive_sync_changes(
        SyncChangeBatch(
            sender_node_id=second_sender_id,
            through_sequence=2,
            changes=[tombstone],
        ),
        sync_requester_node_id=second_sender_id,
        sync_catalog_protocol=synchronization.SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION,
        _token=second_peer.token.get_secret_value(),
    )

    with session_factory() as db:
        assert (
            db.scalar(
                select(Photo).where(
                    Photo.file_path == str(tmp_path / "album/photo.jpg")
                )
            )
            is None
        )
        assert db.get(SyncEntityState, "photo:album/photo.jpg").deleted is True
        assert len(db.scalars(select(SyncChange)).all()) == 3


@pytest.mark.parametrize("resolved_file_size", [100, 200])
def test_received_resolution_state_precedes_stale_conflicting_change(
    tmp_path: Path, monkeypatch, resolved_file_size: int
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    sender_id = uuid4()
    receiver_id = uuid4()
    entity_key = "unsupported:media/clip.mov"
    local_payload = {
        "relative_path": "media/clip.mov",
        "extension": ".mov",
        "file_size": 100,
        "modified_ns": 10,
    }
    stale_payload = {**local_payload, "file_size": 150, "modified_ns": 20}
    resolved_payload = {
        **local_payload,
        "file_size": resolved_file_size,
        "modified_ns": 30,
    }
    with session_factory() as db:
        db.info["catalog_sync_importing"] = True
        db.add(SyncNode(id=1, node_id=receiver_id, sequence=0))
        db.add(
            UnsupportedFile(
                location="library",
                relative_path="media/clip.mov",
                extension=".mov",
                file_size=local_payload["file_size"],
                modified_ns=local_payload["modified_ns"],
                last_seen_scan_id=uuid4(),
            )
        )
        db.add(
            SyncEntityState(
                entity_key=entity_key,
                entity_type="unsupported",
                payload=json.dumps(local_payload),
                version=json.dumps({str(receiver_id): 1}),
                deleted=False,
                last_sequence=0,
            )
        )
        db.commit()
        db.info.pop("catalog_sync_importing", None)

    result = main.receive_sync_changes(
        SyncChangeBatch(
            sender_node_id=sender_id,
            through_sequence=1,
            changes=[
                {
                    "sequence": 1,
                    "origin_node_id": str(sender_id),
                    "origin_sequence": 1,
                    "entity_key": entity_key,
                    "entity_type": "unsupported",
                    "payload": stale_payload,
                    "version": {str(sender_id): 1},
                    "deleted": False,
                }
            ],
            resolved_states=[
                SyncResolvedState(
                    entity_key=entity_key,
                    entity_type="unsupported",
                    payload=resolved_payload,
                    version={str(sender_id): 2, str(receiver_id): 1},
                    deleted=False,
                )
            ],
        ),
        sync_requester_node_id=sender_id,
        sync_catalog_protocol=synchronization.SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION,
        _token="shared-secret",
    )

    assert result["received_sequence"] == 1
    with session_factory() as db:
        unsupported = db.scalar(
            select(UnsupportedFile).where(
                UnsupportedFile.location == "library",
                UnsupportedFile.relative_path == "media/clip.mov",
            )
        )
        assert unsupported is not None
        assert unsupported.file_size == resolved_file_size
        assert unsupported.modified_ns == (
            10 if resolved_file_size == local_payload["file_size"] else 30
        )
        state = db.get(SyncEntityState, entity_key)
        assert state is not None
        assert json.loads(state.version)[str(sender_id)] == 2
        assert db.get(SyncPeerState, sender_id).received_sequence == 1


def test_identical_bootstrapped_records_do_not_show_conflicts() -> None:
    local = {
        "entity_key": "photo:photo.jpg",
        "entity_type": "photo",
        "payload": {
            "photo_id": str(uuid4()),
            "modified_at": "2025-01-01T00:00:00+00:00",
            "sha256": "a" * 64,
        },
        "version": {"local-node": 1},
        "deleted": False,
    }
    remote = {
        **local,
        "payload": {
            "photo_id": str(uuid4()),
            "modified_at": "2025-01-02T00:00:00+00:00",
            "sha256": "a" * 64,
        },
        "version": {"peer-node": 1},
    }

    assert main._sync_conflict("photo:photo.jpg", local, remote) is None

    remote["payload"]["sha256"] = "b" * 64
    conflict = main._sync_conflict("photo:photo.jpg", local, remote)

    assert conflict is not None
    assert conflict.relative_path == "photo.jpg"


def test_photo_capture_timezone_marker_is_normalized_for_sync(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    local_node_id = uuid4()
    peer_node_id = uuid4()
    local = {
        "entity_key": "photo:photo.jpg",
        "entity_type": "photo",
        "payload": {
            "photo_id": str(uuid4()),
            "modified_at": "2025-01-01T00:00:00",
            "relative_path": "photo.jpg",
            "captured_at": "2020-05-04T12:30:00+00:00",
        },
        "version": {str(local_node_id): 1},
        "deleted": False,
    }
    remote = {
        **local,
        "payload": {
            **local["payload"],
            "photo_id": str(uuid4()),
            "captured_at": "2020-05-04T12:30:00",
        },
        "version": {str(peer_node_id): 1},
    }

    assert main._sync_conflict("photo:photo.jpg", local, remote) is None

    remote["payload"]["captured_at"] = "2020-05-04T12:31:00"
    assert main._sync_conflict("photo:photo.jpg", local, remote) is not None

    with session_factory() as db:
        change = synchronization.record_change(
            db,
            entity_type="photo",
            entity_key=local["entity_key"],
            payload=local["payload"],
            version=local["version"],
            origin_node_id=local_node_id,
            origin_sequence=1,
        )
        db.commit()
        stored = db.get(SyncEntityState, local["entity_key"])
        assert stored is not None
        assert json.loads(stored.payload)["captured_at"] == "2020-05-04T12:30:00"
        assert change is not None
        serialized = synchronization.change_to_dict(change)
        assert serialized["payload"]["captured_at"] == "2020-05-04T12:30:00"


def test_identical_file_fingerprints_ignore_filesystem_timestamp_conflicts() -> None:
    local = {
        "entity_key": "fingerprint:photo.jpg",
        "entity_type": "fingerprint",
        "payload": {
            "sha256": "a" * 64,
            "modified_ns": 1,
            "storyboard_fingerprints": '[{"hash":"left"}]',
        },
        "version": {"local-node": 1},
        "deleted": False,
    }
    remote = {
        **local,
        "payload": {
            "sha256": "a" * 64,
            "modified_ns": 2,
            "storyboard_fingerprints": '[{"hash":"right"}]',
        },
        "version": {"peer-node": 1},
    }

    assert main._sync_conflict("fingerprint:photo.jpg", local, remote) is None

    remote["payload"]["sha256"] = "b" * 64
    assert main._sync_conflict("fingerprint:photo.jpg", local, remote) is not None


def test_unsupported_file_modification_time_is_not_a_conflict_but_size_is() -> None:
    local = {
        "entity_key": "unsupported:media/clip.mov",
        "entity_type": "unsupported",
        "payload": {
            "relative_path": "media/clip.mov",
            "extension": ".mov",
            "file_size": 100,
            "modified_ns": 1,
        },
        "version": {"local-node": 1},
        "deleted": False,
    }
    remote = {
        **local,
        "payload": {
            **local["payload"],
            "modified_ns": 2,
        },
        "version": {"peer-node": 1},
    }

    assert main._sync_conflict(local["entity_key"], local, remote) is None

    remote["payload"]["file_size"] = 101
    assert main._sync_conflict(local["entity_key"], local, remote) is not None


def test_preview_archive_imports_only_managed_jpeg_files(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    local_id = uuid4()
    remote_id = str(uuid4())
    with session_factory() as db:
        source = Source(root_path=str(tmp_path))
        db.add(source)
        db.flush()
        db.add(
            Photo(
                id=local_id,
                source_id=source.id,
                file_path=str(tmp_path / "photo.jpg"),
                file_name="photo.jpg",
                file_size=10,
                availability="available",
            )
        )
        db.flush()
        buffer = BytesIO()
        with ZipFile(buffer, "w", compression=ZIP_STORED) as archive:
            archive.writestr(f"{remote_id}/0.jpg", b"\xff\xd8\xffpreview")

        assert synchronization.apply_preview_archive(
            db, buffer.getvalue(), {remote_id: "photo.jpg"}
        ) == 1
        db.commit()
        photo = db.get(Photo, local_id)
        preview = tmp_path / "cache" / local_id.hex[:2] / f"{local_id}.jpg"

        assert preview.read_bytes() == b"\xff\xd8\xffpreview"
        assert photo.thumbnail_path == str(preview)


def test_preview_archive_rejects_unsafe_paths_and_non_jpegs(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    remote_id = str(uuid4())

    def archive_with(name: str, content: bytes) -> bytes:
        buffer = BytesIO()
        with ZipFile(buffer, "w", compression=ZIP_STORED) as archive:
            archive.writestr(name, content)
        return buffer.getvalue()

    with session_factory() as db:
        with pytest.raises(ValueError, match="unsafe filename"):
            synchronization.apply_preview_archive(
                db,
                archive_with(f"../{remote_id}/0.jpg", b"\xff\xd8\xffimage"),
                {remote_id: "photo.jpg"},
            )
        with pytest.raises(ValueError, match="not a JPEG"):
            synchronization.apply_preview_archive(
                db,
                archive_with(f"{remote_id}/0.jpg", b"not an image"),
                {remote_id: "photo.jpg"},
            )


@pytest.mark.parametrize(
    "url",
    [
        "https://peer.example/api",
        "https://user:password@peer.example",
        "https://peer.example/?token=secret",
        "not a URL",
    ],
)
def test_peer_urls_must_be_origins_without_embedded_secrets_or_paths(url: str) -> None:
    with pytest.raises(ValueError):
        synchronization.validate_remote_url(url)
