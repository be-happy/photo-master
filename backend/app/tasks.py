import base64
import hashlib
import json
import logging
import os
import stat as stat_module
import threading
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from functools import wraps
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

import rawpy
from celery import Celery
from celery.exceptions import Retry
from celery.signals import (
    task_postrun,
    task_prerun,
    task_received,
    worker_ready,
    worker_shutdown,
)
from kombu import Queue
from kombu.transport.redis import Channel as RedisChannel
from redis import Redis
from sqlalchemy import (
    and_,
    case,
    column,
    delete,
    func,
    Integer,
    literal,
    or_,
    select,
    String,
    text,
    tuple_,
    union,
    union_all,
    update,
    values,
)
from sqlalchemy.engine import Connection

from app.config import get_settings
from app.db import SessionLocal, engine, visual_bucket_index_is_current
from app.errors import truncate_error_message
from app.exclusions import is_excluded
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
    ScanExclusion,
    ScanExternalPath,
    ScanItem,
    ScanPhotoContribution,
    ScanSourceCount,
    Source,
    UnsupportedFile,
    utc_now,
)
from app.previews import inbox_preview_path, library_preview_path
from app.previews import (
    inbox_storyboard_preview_path,
    storyboard_preview_path,
)
from app.source_inventory_cache import (
    get_source_inventory_summary,
    mark_source_inventory_stale,
)
from app.synchronization import install_sync_tracking, record_unsupported_tombstone
from app.processing import (
    VIDEO_EXTENSIONS,
    SUPPORTED_EXTENSIONS,
    analyze_video,
    analyze_photo,
    is_video_path,
    visual_analysis_fingerprints,
    storyboard_visual_fingerprints,
    VIDEO_MATCH_PREVIEW_SAMPLE_INDICES,
    VIDEO_MATCH_SAMPLE_COUNT,
    visual_full_frame_bands,
    visual_full_frame_region_bands,
    visual_hash_bands,
    visual_hash_distance_values,
    visual_hash_values,
    visual_region_bands,
    visual_region_fingerprint_bands,
    visual_color_similarity,
)
from app.visual_matching import images_are_geometric_matches

WORKER_QUEUE = "celery"
TRAVERSAL_QUEUE = "traversal"
MATCHING_QUEUE = "matching"
VIDEO_QUEUE = "video"
DEDICATED_WORKER_QUEUES = (VIDEO_QUEUE,)
ALL_WORKER_QUEUES = (TRAVERSAL_QUEUE, WORKER_QUEUE, MATCHING_QUEUE, VIDEO_QUEUE)
WORKER_QUEUES = ALL_WORKER_QUEUES
DEFAULT_WORKER_CAPACITIES = {
    "traversal": 1,
    "processing": 2,
    "matching": 1,
    "video": 1,
}
WORKER_CAPACITIES_KEY = "workers:capacities"
WORKER_QUEUE_CAPACITY_KEYS = {
    TRAVERSAL_QUEUE: "traversal",
    WORKER_QUEUE: "processing",
    MATCHING_QUEUE: "matching",
    VIDEO_QUEUE: "video",
}
WORKER_ROLE_QUEUES = {
    "traversal": (TRAVERSAL_QUEUE,),
    "processing": (WORKER_QUEUE,),
    "matching": (MATCHING_QUEUE,),
    "video": DEDICATED_WORKER_QUEUES,
}
VIDEO_FRAME_COUNT = 3
LEGACY_PROCESSING_QUEUE = "legacy-processing-hold"
LEGACY_MATCHING_HOLD_QUEUE = "legacy-matching-hold"
LEGACY_MATCHING_ITEMS_HOLD_QUEUE = "legacy-matching-items-hold"
TRAVERSAL_PRIORITY = 1
PROCESSING_PRIORITY = 5
INBOX_MATCH_PRIORITY = PROCESSING_PRIORITY
BROKER_PRIORITY_STEPS = (0, TRAVERSAL_PRIORITY, PROCESSING_PRIORITY, 9)
_TRAVERSAL_LOCK_ID = 7_439_128_016
settings = get_settings()
celery_app = Celery(
    "photo_master",
    broker=settings.redis_url,
    backend=settings.redis_url,
)
celery_app.conf.update(
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    task_default_queue=WORKER_QUEUE,
    task_default_priority=PROCESSING_PRIORITY,
    task_queues=tuple(Queue(queue, routing_key=queue) for queue in ALL_WORKER_QUEUES),
    task_routes={
        "app.scan_library": {
            "queue": TRAVERSAL_QUEUE,
            "priority": TRAVERSAL_PRIORITY,
        },
        "app.scan_inbox": {
            "queue": TRAVERSAL_QUEUE,
            "priority": TRAVERSAL_PRIORITY,
        },
        "app.process_inbox_match": {
            "queue": MATCHING_QUEUE,
            "priority": INBOX_MATCH_PRIORITY,
        },
    },
    broker_transport_options={
        "priority_steps": list(BROKER_PRIORITY_STEPS),
        "queue_order_strategy": "priority",
    },
)
control_redis = Redis.from_url(settings.control_redis_url, decode_responses=True)
broker_redis = Redis.from_url(settings.redis_url, decode_responses=True)
logger = logging.getLogger(__name__)
install_sync_tracking()
_worker_heartbeat_threads: dict[str, threading.Event] = {}
_local_traversal_lock = threading.Lock()
_traversal_lock_connections: dict[str, Connection | None] = {}
_MIN_VISUAL_COLOR_SIMILARITY = 0.65
_MAX_REGIONAL_VISUAL_DISTANCE = 4
_MIN_REGIONAL_VISUAL_SUPPORT = 2
_MAX_VISUAL_CANDIDATES_TO_VERIFY = 20
_VISUAL_MATCH_PROGRESS_INTERVAL = 1000
_MAX_VIDEO_FRAME_HASH_DISTANCE = 8
_MIN_VIDEO_FRAME_COLOR_SIMILARITY = 0.7
_MIN_VIDEO_FRAME_SUPPORT = 4
_MAX_AVERAGE_VIDEO_FRAME_HASH_DISTANCE = 4
_MIN_VIDEO_DURATION_RATIO = 0.25
_MAX_VIDEO_MATCH_RESULTS = 5


def _worker_key(hostname: str, kind: str) -> str:
    return f"workers:{kind}:{hostname}"


def _active_task_key(hostname: str, task_id: str) -> str:
    return f"{_worker_key(hostname, 'active')}:{task_id}"


def worker_queues_for_hostname(hostname: str) -> tuple[str, ...]:
    assignment = control_redis.get(_worker_assignment_key(hostname))
    if assignment:
        queues = tuple(json.loads(assignment))
        if queues:
            return queues
    role = control_redis.get(_worker_role_key(hostname)) or "processing"
    return WORKER_ROLE_QUEUES.get(role, (WORKER_QUEUE,))


def _configured_worker_capacity(queue: str) -> int:
    capacity_key = WORKER_QUEUE_CAPACITY_KEYS[queue]
    value = control_redis.hget(WORKER_CAPACITIES_KEY, capacity_key)
    if value is None:
        return DEFAULT_WORKER_CAPACITIES[capacity_key]
    try:
        capacity = int(value)
    except ValueError as error:
        raise ValueError(
            f"Invalid configured capacity for queue {capacity_key}: {value}"
        ) from error
    if capacity < 1 or capacity > 10:
        raise ValueError(
            f"Configured capacity for queue {capacity_key} is out of range: {capacity}"
        )
    return capacity


def _sync_worker_capacity(sender, queue: str) -> tuple[int, int]:
    target_capacity = _configured_worker_capacity(queue)
    worker = getattr(sender, "controller", sender)
    autoscaler = worker.autoscaler
    if autoscaler is None:
        raise RuntimeError(f"Worker for queue {queue} has no runtime autoscaler")
    if (
        autoscaler.max_concurrency != target_capacity
        or autoscaler.min_concurrency != target_capacity
        or autoscaler.processes != target_capacity
    ):
        autoscaler.update(max=target_capacity, min=target_capacity)
    current_capacity = sender.pool.num_processes
    return current_capacity, target_capacity


def _worker_assignment_key(hostname: str) -> str:
    return f"workers:queues:{hostname}"


def _worker_role_key(hostname: str) -> str:
    return f"workers:role:{hostname}"


def _reserved_task_key(hostname: str, task_id: str) -> str:
    return f"workers:reserved:{hostname}:{task_id}"


def _live_worker_hostnames() -> list[str]:
    live_hosts = []
    now = utc_now()
    for key in control_redis.scan_iter("workers:heartbeat:*"):
        hostname = key.rsplit(":", 1)[-1]
        heartbeat = control_redis.hget(key, "heartbeat_at")
        if not heartbeat:
            continue
        try:
            heartbeat_at = datetime.fromisoformat(heartbeat)
        except ValueError:
            continue
        if (now - heartbeat_at).total_seconds() <= 30:
            live_hosts.append(hostname)
    return sorted(live_hosts)


def _allocate_worker_queues(
    worker_names: list[str],
    *,
    traversal_pending: bool,
    traversal_active: bool,
    matching_pending: bool,
    processing_pending: bool,
    busy_workers: set[str] | None = None,
    matching_in_progress: bool = False,
    already_matching_workers: set[str] | None = None,
) -> dict[str, str]:
    busy_workers = busy_workers or set()
    available = sorted(set(worker_names) - busy_workers)
    already_matching_workers = already_matching_workers or set()
    assignments: dict[str, str] = {}
    if traversal_pending and not traversal_active and available:
        assignments[available.pop(0)] = TRAVERSAL_QUEUE

    if not available:
        return assignments
    if matching_pending and processing_pending and not matching_in_progress:
        matching_workers = sorted(set(available) & already_matching_workers)
        if matching_workers:
            matching_worker = matching_workers[0]
            available.remove(matching_worker)
        else:
            matching_worker = available.pop(0)
        assignments[matching_worker] = MATCHING_QUEUE
        assignments.update({worker: WORKER_QUEUE for worker in available})
    elif matching_pending and processing_pending:
        matching_workers = sorted(set(available) & already_matching_workers)
        if matching_workers:
            matching_worker = matching_workers[0]
            assignments[matching_worker] = MATCHING_QUEUE
            available.remove(matching_worker)
        assignments.update({worker: WORKER_QUEUE for worker in available})
    elif matching_pending:
        assignments.update({worker: MATCHING_QUEUE for worker in available})
    else:
        assignments.update({worker: WORKER_QUEUE for worker in available})
    return assignments


def _pending_work_counts() -> tuple[bool, bool, bool]:
    with SessionLocal() as db:
        traversal_pending = bool(
            db.scalar(
                select(func.count())
                .select_from(Scan)
                .where(Scan.status == "queued")
            )
            or db.scalar(
                select(func.count())
                .select_from(InboxScan)
                .where(InboxScan.status == "queued")
            )
            or db.scalar(
                select(func.count())
                .select_from(ScanItem)
                .join(Scan, Scan.id == ScanItem.scan_id)
                .where(
                    ScanItem.scan_type == "library",
                    ScanItem.item_kind == "directory",
                    ScanItem.status == "queued",
                    Scan.status.in_(("queued", "scanning")),
                )
            )
        )
        matching_pending = bool(
            db.scalar(
                select(func.count())
                .select_from(ScanItem)
                .join(InboxScan, InboxScan.id == ScanItem.scan_id)
                .where(
                    ScanItem.scan_type == "inbox",
                    ScanItem.item_kind == "match",
                    ScanItem.status == "queued",
                    InboxScan.status.in_(("queued", "scanning")),
                )
            )
            or db.scalar(
                select(func.count())
                .select_from(ScanItem)
                .where(
                    ScanItem.scan_type == "inbox",
                    ScanItem.item_kind == "match_retry",
                    ScanItem.status == "queued",
                )
            )
        )
        processing_pending = bool(
            db.scalar(
                select(func.count())
                .select_from(ScanItem)
                .join(Scan, Scan.id == ScanItem.scan_id)
                .where(
                    ScanItem.scan_type == "library",
                    ScanItem.item_kind != "directory",
                    ScanItem.status == "queued",
                    Scan.status.in_(("queued", "scanning")),
                )
            )
            or db.scalar(
                select(func.count())
                .select_from(ScanItem)
                .join(InboxScan, InboxScan.id == ScanItem.scan_id)
                .where(
                    ScanItem.scan_type == "inbox",
                    ScanItem.item_kind != "match",
                    ScanItem.item_kind != "match_retry",
                    ScanItem.status == "queued",
                    InboxScan.status.in_(("queued", "scanning")),
                )
            )
            or db.scalar(
                select(func.count())
                .select_from(PhotoJob)
                .join(Scan, Scan.id == PhotoJob.scan_id)
                .where(PhotoJob.status == "queued")
                .where(Scan.status.in_(("queued", "scanning")))
            )
        )
    processing_pending = processing_pending or bool(
        _broker_queue_depth(WORKER_QUEUE)
    )
    return traversal_pending, matching_pending, processing_pending


def _broker_queue_depth(queue_name: str) -> int:
    depth = broker_redis.llen(queue_name)
    for priority in BROKER_PRIORITY_STEPS[1:]:
        depth += broker_redis.llen(f"{queue_name}\x06\x16{priority}")
    return depth


def remove_legacy_matching_queue_binding() -> int:
    with celery_app.connection_for_write() as connection:
        channel = connection.channel()
        channel.queue_unbind(
            queue=MATCHING_QUEUE,
            exchange=WORKER_QUEUE,
            routing_key=WORKER_QUEUE,
        )
        binding_key = RedisChannel.keyprefix_queue % WORKER_QUEUE
        binding = RedisChannel.sep.join((WORKER_QUEUE, "", MATCHING_QUEUE))
        return broker_redis.srem(binding_key, binding)


def _queued_inbox_item_ids(queue_name: str) -> set[UUID]:
    queue_keys = [queue_name]
    queue_keys.extend(
        broker_redis.scan_iter(match=f"{queue_name}\x06\x16*")
    )
    item_ids: set[UUID] = set()
    for queue_key in queue_keys:
        for raw_message in broker_redis.lrange(queue_key, 0, -1):
            message = json.loads(raw_message)
            if message.get("headers", {}).get("task") != "app.process_inbox_item":
                continue
            payload = json.loads(base64.b64decode(message["body"]))
            item_ids.add(UUID(payload[0][0]))
    return item_ids


def migrate_legacy_matching_tasks() -> int:
    lock_key = "workers:migrate:legacy-matches"
    complete_key = f"{lock_key}:complete"
    lock_token = str(uuid4())
    try:
        if control_redis.get(complete_key) == "1":
            return 0
        if not control_redis.set(lock_key, lock_token, nx=True, ex=300):
            return 0
    except Exception:
        logger.exception("Could not acquire legacy task migration lock")
        raise

    moved = 0
    held = Queue(
        LEGACY_PROCESSING_QUEUE,
        routing_key=LEGACY_PROCESSING_QUEUE,
        durable=True,
    )
    try:
        matching_queue = celery_app.amqp.queues[MATCHING_QUEUE]
        traversal_queue = celery_app.amqp.queues[TRAVERSAL_QUEUE]
        with celery_app.connection_for_write() as connection:
            channel = connection.channel()
            producer = celery_app.amqp.Producer(channel)
            matching_queue.bind(channel).declare()
            traversal_queue.bind(channel).declare()
            held.bind(channel).declare()

            def republish(message, queue) -> None:
                properties = {
                    key: message.properties[key]
                    for key in (
                        "correlation_id",
                        "reply_to",
                        "delivery_mode",
                        "expiration",
                        "timestamp",
                        "type",
                        "user_id",
                        "app_id",
                    )
                    if message.properties.get(key) is not None
                }
                producer.publish(
                    message.payload,
                    exchange=queue.exchange,
                    routing_key=queue.routing_key,
                    serializer="json",
                    headers=message.headers,
                    priority=message.properties.get("priority", 0),
                    declare=[queue],
                    **properties,
                )

            def restore_held_messages() -> None:
                held_count = _broker_queue_depth(LEGACY_PROCESSING_QUEUE)
                for _ in range(held_count):
                    message = channel.basic_get(LEGACY_PROCESSING_QUEUE)
                    if message is None:
                        break
                    try:
                        republish(message, celery_app.amqp.queues[WORKER_QUEUE])
                    except Exception:
                        message.reject(requeue=True)
                        raise
                    message.ack()

            restore_held_messages()
            queued_count = _broker_queue_depth(WORKER_QUEUE)
            try:
                for _ in range(queued_count):
                    message = channel.basic_get(WORKER_QUEUE)
                    if message is None:
                        break
                    task_name = message.headers.get("task")
                    if task_name == "app.process_inbox_match":
                        target_queue = matching_queue
                    elif task_name in {"app.scan_library", "app.scan_inbox"}:
                        target_queue = traversal_queue
                    else:
                        target_queue = held
                    try:
                        republish(message, target_queue)
                    except Exception:
                        message.reject(requeue=True)
                        raise
                    message.ack()
                    if target_queue is matching_queue:
                        moved += 1
            finally:
                restore_held_messages()
        control_redis.set(complete_key, "1")
        return moved
    finally:
        try:
            control_redis.eval(
                "if redis.call('get', KEYS[1]) == ARGV[1] then "
                "return redis.call('del', KEYS[1]) else return 0 end",
                1,
                lock_key,
                lock_token,
            )
        except Exception:
            logger.exception("Could not release legacy task migration lock")


def migrate_misrouted_matching_tasks() -> int:
    lock_key = "workers:migrate:matching-copies"
    complete_key = f"{lock_key}:complete"
    lock_token = str(uuid4())
    try:
        if control_redis.get(complete_key) == "1":
            return 0
        if not control_redis.set(lock_key, lock_token, nx=True, ex=300):
            return 0
    except Exception:
        logger.exception("Could not acquire duplicate task migration lock")
        raise

    migrated = 0
    items_hold = Queue(
        LEGACY_MATCHING_ITEMS_HOLD_QUEUE,
        routing_key=LEGACY_MATCHING_ITEMS_HOLD_QUEUE,
        durable=True,
    )
    other_hold = Queue(
        LEGACY_MATCHING_HOLD_QUEUE,
        routing_key=LEGACY_MATCHING_HOLD_QUEUE,
        durable=True,
    )
    try:
        with celery_app.connection_for_write() as connection:
            channel = connection.channel()
            producer = celery_app.amqp.Producer(channel)
            matching_queue = celery_app.amqp.queues[MATCHING_QUEUE]
            processing_queue = celery_app.amqp.queues[WORKER_QUEUE]
            traversal_queue = celery_app.amqp.queues[TRAVERSAL_QUEUE]
            items_hold.bind(channel).declare()
            other_hold.bind(channel).declare()

            def republish(message, queue) -> None:
                properties = {
                    key: message.properties[key]
                    for key in (
                        "correlation_id",
                        "reply_to",
                        "delivery_mode",
                        "expiration",
                        "timestamp",
                        "type",
                        "user_id",
                        "app_id",
                    )
                    if message.properties.get(key) is not None
                }
                producer.publish(
                    message.payload,
                    exchange=queue.exchange,
                    routing_key=queue.routing_key,
                    serializer="json",
                    headers=message.headers,
                    priority=message.properties.get("priority", 0),
                    declare=[queue],
                    **properties,
                )

            for hold_queue in (items_hold, other_hold):
                held_count = _broker_queue_depth(hold_queue.name)
                for _ in range(held_count):
                    message = channel.basic_get(hold_queue.name)
                    if message is None:
                        break
                    try:
                        republish(message, matching_queue)
                    except Exception:
                        message.reject(requeue=True)
                        raise
                    message.ack()

            queued_count = _broker_queue_depth(MATCHING_QUEUE)
            processing_item_ids = _queued_inbox_item_ids(WORKER_QUEUE)
            queued_item_ids: set[UUID] = set()
            for _ in range(queued_count):
                message = channel.basic_get(MATCHING_QUEUE)
                if message is None:
                    break
                task_name = message.headers.get("task")
                if task_name == "app.process_inbox_item":
                    queued_item_ids.add(UUID(message.payload[0][0]))
                    hold_queue = items_hold
                else:
                    hold_queue = other_hold
                try:
                    republish(message, hold_queue)
                except Exception:
                    message.reject(requeue=True)
                    raise
                message.ack()

            item_statuses: dict[UUID, str] = {}
            item_ids = list(queued_item_ids)
            with SessionLocal() as db:
                for start in range(0, len(item_ids), 500):
                    item_statuses.update(
                        db.execute(
                            select(ScanItem.id, ScanItem.status).where(
                                ScanItem.id.in_(item_ids[start : start + 500])
                            )
                        ).all()
                    )

            kept_item_ids: set[UUID] = set()
            held_item_count = _broker_queue_depth(LEGACY_MATCHING_ITEMS_HOLD_QUEUE)
            for _ in range(held_item_count):
                message = channel.basic_get(LEGACY_MATCHING_ITEMS_HOLD_QUEUE)
                if message is None:
                    break
                item_id = UUID(message.payload[0][0])
                should_keep = (
                    item_statuses.get(item_id) in {"queued", "processing"}
                    and item_id not in kept_item_ids
                    and item_id not in processing_item_ids
                )
                if should_keep:
                    try:
                        republish(message, processing_queue)
                    except Exception:
                        message.reject(requeue=True)
                        raise
                    kept_item_ids.add(item_id)
                    migrated += 1
                message.ack()

            held_other_count = _broker_queue_depth(LEGACY_MATCHING_HOLD_QUEUE)
            for _ in range(held_other_count):
                message = channel.basic_get(LEGACY_MATCHING_HOLD_QUEUE)
                if message is None:
                    break
                task_name = message.headers.get("task")
                if task_name == "app.process_inbox_match":
                    target_queue = matching_queue
                elif task_name in {"app.scan_library", "app.scan_inbox"}:
                    target_queue = traversal_queue
                else:
                    target_queue = processing_queue
                try:
                    republish(message, target_queue)
                except Exception:
                    message.reject(requeue=True)
                    raise
                message.ack()

        control_redis.set(complete_key, "1")
        return migrated
    finally:
        try:
            control_redis.eval(
                "if redis.call('get', KEYS[1]) == ARGV[1] then "
                "return redis.call('del', KEYS[1]) else return 0 end",
                1,
                lock_key,
                lock_token,
            )
        except Exception:
            logger.exception("Could not release duplicate task migration lock")


def _set_worker_queues(hostname: str, desired: tuple[str, ...]) -> None:
    assignment_key = _worker_assignment_key(hostname)
    current_value = control_redis.get(assignment_key)
    current = (
        tuple(json.loads(current_value))
        if current_value is not None
        else (WORKER_QUEUE,)
    )
    if current == desired:
        return
    for queue in current:
        if queue not in desired:
            celery_app.control.cancel_consumer(queue, destination=[hostname])
    for queue in desired:
        if queue not in current:
            celery_app.control.add_consumer(queue, destination=[hostname])
    control_redis.set(assignment_key, json.dumps(desired))


def rebalance_worker_queues() -> None:
    lock_key = "workers:scheduler:lock"
    lock_token = str(uuid4())
    try:
        if _workers_are_paused() or not control_redis.set(
            lock_key, lock_token, nx=True, ex=30
        ):
            return
    except Exception:
        logger.exception("Could not acquire worker scheduler lock")
        return
    try:
        hostnames = [
            hostname
            for hostname in _live_worker_hostnames()
            if control_redis.get(_worker_role_key(hostname)) != "video"
        ]
        traversal_pending, matching_pending, processing_pending = (
            _pending_work_counts()
        )
        traversal_active = False
        matching_in_progress = False
        active_matching_hosts: set[str] = set()
        busy_workers: set[str] = set()
        for hostname in hostnames:
            reserved_keys = control_redis.scan_iter(
                f"workers:reserved:{hostname}:*"
            )
            for reserved_key in reserved_keys:
                reserved_task = control_redis.hgetall(reserved_key)
                if reserved_task:
                    busy_workers.add(hostname)
                    task_name = reserved_task.get("task_name")
                    traversal_active |= task_name in {
                        "app.scan_library",
                        "app.scan_inbox",
                    }
                    if task_name == "app.process_inbox_match":
                        matching_in_progress = True
                        active_matching_hosts.add(hostname)
            active_keys = control_redis.scan_iter(
                f"{_worker_key(hostname, 'active')}:*"
            )
            for active_key in active_keys:
                active_task = control_redis.hgetall(active_key)
                if not active_task:
                    continue
                busy_workers.add(hostname)
                task_name = active_task.get("task_name")
                traversal_active |= task_name in {
                    "app.scan_library",
                    "app.scan_inbox",
                }
                if task_name == "app.process_inbox_match":
                    matching_in_progress = True
                    active_matching_hosts.add(hostname)
        already_matching_workers = {
            hostname for hostname in hostnames
            if MATCHING_QUEUE in worker_queues_for_hostname(hostname)
        }
        already_matching_workers.update(active_matching_hosts)
        assignments = _allocate_worker_queues(
            hostnames,
            traversal_pending=traversal_pending,
            traversal_active=traversal_active,
            matching_pending=matching_pending,
            processing_pending=processing_pending,
            busy_workers=busy_workers,
            matching_in_progress=matching_in_progress,
            already_matching_workers=already_matching_workers,
        )
        for hostname, queue in assignments.items():
            _set_worker_queues(hostname, (queue,))
    except Exception:
        logger.exception("Could not rebalance worker queues")
    finally:
        try:
            control_redis.eval(
                "if redis.call('get', KEYS[1]) == ARGV[1] then "
                "return redis.call('del', KEYS[1]) else return 0 end",
                1,
                lock_key,
                lock_token,
            )
        except Exception:
            logger.exception("Could not release worker scheduler lock")


def _workers_are_paused() -> bool:
    return control_redis.get("workers:paused") == "1"


def _acquire_traversal_lock(task_id: str) -> bool:
    if engine.dialect.name != "postgresql":
        acquired = _local_traversal_lock.acquire(blocking=False)
        if acquired:
            _traversal_lock_connections[task_id] = None
        return acquired

    connection = engine.connect()
    try:
        acquired = connection.execute(
            text("SELECT pg_try_advisory_lock(:lock_id)"),
            {"lock_id": _TRAVERSAL_LOCK_ID},
        ).scalar_one()
    except Exception:
        connection.close()
        raise
    if not acquired:
        connection.close()
        return False
    _traversal_lock_connections[task_id] = connection
    return True


def _release_traversal_lock(task_id: str) -> None:
    if task_id not in _traversal_lock_connections:
        return
    connection = _traversal_lock_connections.pop(task_id)
    if connection is None:
        _local_traversal_lock.release()
        return
    try:
        connection.execute(
            text("SELECT pg_advisory_unlock(:lock_id)"),
            {"lock_id": _TRAVERSAL_LOCK_ID},
        )
    except Exception:
        logger.exception("Could not release traversal lock for task %s", task_id)
    finally:
        connection.close()


def _older_library_scan_is_unfinished(db, scan: Scan) -> bool:
    return (
        db.scalar(
            select(Scan.id)
            .where(
                Scan.source_id == scan.source_id,
                Scan.id != scan.id,
                or_(
                    Scan.created_at < scan.created_at,
                    and_(
                        Scan.created_at == scan.created_at,
                        Scan.id < scan.id,
                    ),
                ),
                Scan.status.in_(("queued", "scanning")),
                or_(
                    Scan.traversal_complete.is_(False),
                    Scan.items_finished < Scan.items_total,
                ),
            )
            .limit(1)
        )
        is not None
    )


def _mark_library_scan_queued(scan_id: str) -> None:
    try:
        control_redis.set(
            f"scans:queued:library:{scan_id}",
            str(int(utc_now().timestamp())),
            ex=24 * 60 * 60,
        )
    except Exception:
        logger.exception("Could not record queued Library scan %s", scan_id)


def _serialize_traversal(function):
    @wraps(function)
    def wrapped(self, first_id: str, *args, **kwargs):
        if function.__name__ == "scan_library_directory":
            scan_id = args[0]
            task_id = self.request.id or first_id
        else:
            scan_id = first_id
            task_id = self.request.id or scan_id
        if not _acquire_traversal_lock(task_id):
            if function.__name__ == "scan_library":
                _mark_library_scan_queued(scan_id)
            raise self.retry(countdown=5)
        try:
            if function.__name__ in {"scan_library", "scan_library_directory"}:
                with SessionLocal() as db:
                    scan = db.get(Scan, UUID(scan_id))
                    if scan is None or scan.status not in {"queued", "scanning"}:
                        return None
                    has_older_pending_scan = _older_library_scan_is_unfinished(
                        db, scan
                    )
                if has_older_pending_scan:
                    _mark_library_scan_queued(scan_id)
                    raise self.retry(countdown=5)
            return function(self, first_id, *args, **kwargs)
        finally:
            _release_traversal_lock(task_id)

    return wrapped


def _start_worker_heartbeat(sender, **_: object) -> None:
    hostname = sender.hostname
    if hostname in _worker_heartbeat_threads:
        return
    role = os.getenv("WORKER_ROLE", "processing")
    if role == "photo":
        role = "processing"
    queues = WORKER_ROLE_QUEUES.get(role)
    if queues is None:
        raise ValueError(f"Unknown worker role: {role}")
    queue = queues[0]
    try:
        control_redis.hset(
            _worker_key(hostname, "heartbeat"),
            "role",
            role,
        )
        control_redis.set(
            _worker_role_key(hostname), role
        )
    except Exception:
        logger.exception("Could not register worker %s", hostname)
    try:
        current_capacity, target_capacity = _sync_worker_capacity(sender, queue)
        control_redis.hset(
            _worker_key(hostname, "heartbeat"),
            mapping={
                "queue": queue,
                "current_capacity": current_capacity,
                "configured_capacity": target_capacity,
                "capacity_error": "",
            },
        )
    except Exception as error:
        logger.exception(
            "Could not apply initial capacity for worker %s", hostname
        )
        try:
            control_redis.hset(
                _worker_key(hostname, "heartbeat"),
                mapping={
                    "queue": queue,
                    "current_capacity": sender.pool.num_processes,
                    "capacity_error": str(error),
                },
            )
        except Exception:
            logger.exception(
                "Could not report initial capacity failure for worker %s",
                hostname,
            )
    try:
        if _workers_are_paused():
            for queue in queues:
                sender.app.control.cancel_consumer(queue, destination=[hostname])
            control_redis.set(_worker_assignment_key(hostname), "[]")
        else:
            control_redis.set(_worker_assignment_key(hostname), json.dumps(queues))
    except Exception:
        logger.exception("Could not configure queue consumption for worker %s", hostname)
    stop_event = threading.Event()
    _worker_heartbeat_threads[hostname] = stop_event

    def heartbeat() -> None:
        heartbeat_key = _worker_key(hostname, "heartbeat")
        while not stop_event.is_set():
            try:
                try:
                    current_capacity, target_capacity = _sync_worker_capacity(
                        sender, queue
                    )
                    capacity_error = ""
                except Exception as error:
                    logger.exception(
                        "Could not reconcile capacity for worker %s", hostname
                    )
                    current_capacity = sender.pool.num_processes
                    target_capacity = _configured_worker_capacity(queue)
                    capacity_error = str(error)
                control_redis.hset(
                    heartbeat_key,
                    mapping={
                        "heartbeat_at": utc_now().isoformat(),
                        "role": role,
                        "queue": queue,
                        "current_capacity": current_capacity,
                        "configured_capacity": target_capacity,
                        "capacity_error": capacity_error,
                    },
                )
                control_redis.expire(heartbeat_key, 7 * 24 * 60 * 60)
            except Exception:
                logger.exception("Could not publish heartbeat for worker %s", hostname)
            stop_event.wait(2)

    threading.Thread(target=heartbeat, name=f"heartbeat-{hostname}", daemon=True).start()


def _stop_worker_heartbeat(sender, **_: object) -> None:
    hostname = sender.hostname
    stop_event = _worker_heartbeat_threads.pop(hostname, None)
    if stop_event is not None:
        stop_event.set()
    try:
        control_redis.delete(_worker_key(hostname, "heartbeat"))
        control_redis.delete(_worker_key(hostname, "active"))
        control_redis.delete(_worker_assignment_key(hostname))
        control_redis.delete(_worker_role_key(hostname))
        for key in control_redis.scan_iter(
            f"{_worker_key(hostname, 'active')}:*"
        ):
            control_redis.delete(key)
    except Exception:
        logger.exception("Could not clear status for worker %s", hostname)


@task_prerun.connect
def _record_active_task(task_id: str, task, **_: object) -> None:
    hostname = task.request.hostname
    if not hostname:
        return
    try:
        key = _active_task_key(hostname, task_id)
        control_redis.delete(key)
        active_task = {
            "task_id": task_id,
            "task_name": task.name,
            "started_at": utc_now().isoformat(),
            "stage": "Starting task",
        }
        task_args = task.request.args
        if task.name in {
            "app.scan_library",
            "app.scan_inbox",
            "app.process_library_item",
            "app.process_inbox_item",
            "app.process_inbox_match",
        } and task_args:
            active_task["scan_id"] = str(task_args[0])
            if task.name in {
                "app.process_library_item",
                "app.process_inbox_item",
                "app.process_inbox_match",
            } and len(task_args) > 1:
                active_task["scan_id"] = str(task_args[1])
        control_redis.hset(
            key,
            mapping=active_task,
        )
        control_redis.expire(key, 4 * 60 * 60)
        control_redis.delete(_reserved_task_key(hostname, task_id))
        if task.name == "app.scan_library" and task_args:
            control_redis.delete(f"scans:queued:library:{task_args[0]}")
    except Exception:
        logger.exception("Could not record active task %s", task_id)


def _set_active_task_stage(task_id: str, task, stage: str) -> None:
    _update_active_task(task_id, task, stage=stage)


def _update_active_task(task_id: str, task, **updates: str | int) -> None:
    hostname = task.request.hostname
    if not hostname:
        return
    try:
        key = _active_task_key(hostname, task_id)
        if control_redis.hget(key, "task_id") == task_id:
            control_redis.hset(key, mapping=updates)
            control_redis.expire(key, 4 * 60 * 60)
    except Exception:
        logger.exception("Could not update active task %s", task_id)


@task_postrun.connect
def _clear_active_task(task_id: str, task, **_: object) -> None:
    _release_traversal_lock(task_id)
    hostname = task.request.hostname
    if not hostname:
        return
    try:
        control_redis.delete(_reserved_task_key(hostname, task_id))
        key = _active_task_key(hostname, task_id)
        if control_redis.hget(key, "task_id") == task_id:
            control_redis.delete(key)
    except Exception:
        logger.exception("Could not clear active task %s", task_id)


@task_received.connect
def _record_reserved_task(sender, request, **_: object) -> None:
    hostname = request.hostname
    if not hostname:
        return
    try:
        key = _reserved_task_key(hostname, request.id)
        control_redis.hset(
            key,
            mapping={"task_id": request.id, "task_name": request.name},
        )
        control_redis.expire(key, 4 * 60 * 60)
    except Exception:
        logger.exception("Could not record reserved task %s", request.id)


worker_ready.connect(_start_worker_heartbeat)
worker_shutdown.connect(_stop_worker_heartbeat)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def enqueue_photo_job(job: PhotoJob, photo: Photo) -> None:
    options = {"queue": VIDEO_QUEUE} if photo.is_video else {}
    process_photo.apply_async(
        args=[str(job.id)], task_id=str(job.id), **options
    )


def _index_visual_fingerprint(
    db, photo_id: UUID, value: str, region_hashes: list[str] | None = None
) -> None:
    db.execute(delete(PhotoVisualBucket).where(PhotoVisualBucket.photo_id == photo_id))
    db.execute(
        delete(PhotoVisualRegionBucket).where(
            PhotoVisualRegionBucket.photo_id == photo_id
        )
    )
    db.add_all(
        PhotoVisualBucket(photo_id=photo_id, band=band, value=bucket)
        for band, bucket in visual_full_frame_bands(value)
    )
    db.add_all(
        PhotoVisualRegionBucket(
            photo_id=photo_id,
            region_index=region_index,
            band=band,
            value=bucket,
        )
        for region_index, band, bucket in visual_region_fingerprint_bands(
            region_hashes
        )
    )


def _decode_region_hashes(value: str | None) -> list[str]:
    if value is None:
        return []
    hashes = json.loads(value)
    if not isinstance(hashes, list) or not all(
        isinstance(fingerprint, str) and len(fingerprint) == 16
        for fingerprint in hashes
    ):
        raise ValueError("Stored regional visual fingerprints are malformed")
    return hashes


def _corroborated_regional_distance(
    query_hash: str,
    query_regions: list[str],
    catalog_hash: str,
    catalog_regions: list[str],
) -> int | None:
    return _corroborated_regional_distance_values(
        visual_hash_values(query_hash),
        tuple(visual_hash_values(region) for region in set(query_regions)),
        visual_hash_values(catalog_hash),
        tuple(visual_hash_values(region) for region in set(catalog_regions)),
    )


def _corroborated_regional_distance_values(
    query_hash: tuple[int, ...],
    query_regions: tuple[tuple[int, ...], ...],
    catalog_hash: tuple[int, ...],
    catalog_regions: tuple[tuple[int, ...], ...],
) -> int | None:
    query_region_distances = [
        visual_hash_distance_values(catalog_hash, region) for region in query_regions
    ]
    catalog_region_distances = [
        visual_hash_distance_values(query_hash, region) for region in catalog_regions
    ]
    query_region_matches = sum(
        distance <= _MAX_REGIONAL_VISUAL_DISTANCE
        for distance in query_region_distances
    )
    catalog_region_matches = sum(
        distance <= _MAX_REGIONAL_VISUAL_DISTANCE
        for distance in catalog_region_distances
    )
    if (
        max(query_region_matches, catalog_region_matches)
        < _MIN_REGIONAL_VISUAL_SUPPORT
    ):
        return None
    regional_distances = [
        distance
        for distance in (*query_region_distances, *catalog_region_distances)
        if distance <= _MAX_REGIONAL_VISUAL_DISTANCE
    ]
    return min(regional_distances)


def _visual_probe_values(
    db,
    name: str,
    columns: tuple[tuple[str, object], ...],
    rows: list[tuple],
):
    bind = getattr(db, "bind", None)
    if bind is None or bind.dialect.name != "sqlite":
        return values(
            *(column(column_name, column_type) for column_name, column_type in columns),
            name=name,
        ).data(rows).alias()

    chunk_size = 200
    chunk_relations = []
    for chunk_index, start in enumerate(range(0, len(rows), chunk_size)):
        selects = [
            select(
                *(
                    literal(value, type_=column_type).label(column_name)
                    for (column_name, column_type), value in zip(
                        columns, row, strict=True
                    )
                )
            )
            for row in rows[start : start + chunk_size]
        ]
        chunk_relations.append(
            union_all(*selects).subquery(f"{name}_{chunk_index}")
        )
    if len(chunk_relations) == 1:
        return chunk_relations[0]
    return union_all(
        *(select(*relation.c) for relation in chunk_relations)
    ).subquery(name)


def _visual_candidates(
    db,
    value: str,
    color_value: str,
    region_hashes: list[str],
    query_path: Path,
    metrics: dict[str, int | float] | None = None,
    progress_callback: Callable[[int, int], None] | None = None,
) -> list[tuple[Photo, int]]:
    candidates: list[tuple[bool, UUID, int, str]] = []
    query_hash = visual_hash_values(value)
    query_region_values = tuple(
        visual_hash_values(region) for region in set(region_hashes or [])
    )
    fingerprint_scan_started = time.perf_counter()
    if visual_bucket_index_is_current(db):
        candidate_queries = [
            select(PhotoVisualBucket.photo_id).where(
                tuple_(PhotoVisualBucket.band, PhotoVisualBucket.value).in_(
                    visual_hash_bands(value)
                )
            )
        ]
        query_region_probes = {
            (region_hash, band, bucket)
            for region_hash in set(region_hashes or [])
            for band, bucket in visual_full_frame_region_bands(region_hash)
        }
        if len(set(region_hashes or [])) >= _MIN_REGIONAL_VISUAL_SUPPORT:
            query_region_probe_values = _visual_probe_values(
                db,
                "query_region_values",
                (
                    ("region_hash", String(16)),
                    ("band", Integer),
                    ("value", Integer),
                ),
                sorted(query_region_probes),
            )
            candidate_queries.append(
                select(PhotoVisualBucket.photo_id)
                .join(
                    query_region_probe_values,
                    and_(
                        PhotoVisualBucket.band == query_region_probe_values.c.band,
                        PhotoVisualBucket.value == query_region_probe_values.c.value,
                    ),
                )
                .group_by(PhotoVisualBucket.photo_id)
                .having(
                    func.count(
                        func.distinct(query_region_probe_values.c.region_hash)
                    )
                    >= _MIN_REGIONAL_VISUAL_SUPPORT
                )
            )
        catalog_region_values = set(visual_region_bands(value))
        if catalog_region_values:
            query_full_frame_values = _visual_probe_values(
                db,
                "query_full_frame_values",
                (("band", Integer), ("value", Integer)),
                sorted(catalog_region_values),
            )
            candidate_queries.append(
                select(PhotoVisualRegionBucket.photo_id)
                .join(
                    query_full_frame_values,
                    and_(
                        PhotoVisualRegionBucket.band == query_full_frame_values.c.band,
                        PhotoVisualRegionBucket.value
                        == query_full_frame_values.c.value,
                    ),
                )
                .group_by(PhotoVisualRegionBucket.photo_id)
                .having(
                    func.count(
                        func.distinct(PhotoVisualRegionBucket.region_index)
                    )
                    >= _MIN_REGIONAL_VISUAL_SUPPORT
                )
            )
        unindexed_photo_ids = (
            select(PhotoFingerprint.photo_id)
            .where(
                PhotoFingerprint.visual_hash.is_not(None),
                PhotoFingerprint.visual_color_hash.is_not(None),
                ~select(literal(1))
                .where(PhotoVisualBucket.photo_id == PhotoFingerprint.photo_id)
                .exists(),
            )
        )
        candidate_photo_ids = union(
            *candidate_queries, unindexed_photo_ids
        ).cte("visual_candidate_photo_ids")
    else:
        candidate_photo_ids = (
            select(PhotoFingerprint.photo_id)
            .where(
                PhotoFingerprint.visual_hash.is_not(None),
                PhotoFingerprint.visual_color_hash.is_not(None),
            )
            .subquery()
        )
    rows = db.execute(
        select(
            Photo.id,
            Photo.file_path,
            PhotoFingerprint.visual_hash,
            PhotoFingerprint.visual_color_hash,
            PhotoFingerprint.visual_region_hashes,
        )
        .join(PhotoFingerprint, PhotoFingerprint.photo_id == Photo.id)
        .where(Photo.id.in_(select(candidate_photo_ids.c.photo_id)))
        .where(
            PhotoFingerprint.visual_hash.is_not(None),
            PhotoFingerprint.visual_color_hash.is_not(None),
        )
    ).all()
    fingerprint_scan_ms = (time.perf_counter() - fingerprint_scan_started) * 1000
    if progress_callback is not None:
        progress_callback(0, len(rows))
    scoring_ms = 0.0
    for row_index, (
        photo_id,
        file_path,
        fingerprint,
        color_fingerprint,
        stored_regions,
    ) in enumerate(rows, start=1):
        scoring_started = time.perf_counter()
        if fingerprint is not None and color_fingerprint is not None:
            catalog_hash = visual_hash_values(fingerprint)
            full_frame_distance = visual_hash_distance_values(query_hash, catalog_hash)
            if full_frame_distance <= 3:
                if (
                    visual_color_similarity(color_value, color_fingerprint)
                    >= _MIN_VISUAL_COLOR_SIMILARITY
                ):
                    candidates.append((False, photo_id, full_frame_distance, file_path))
            else:
                catalog_region_values = tuple(
                    visual_hash_values(region)
                    for region in set(_decode_region_hashes(stored_regions))
                )
                regional_distance = _corroborated_regional_distance_values(
                    query_hash,
                    query_region_values,
                    catalog_hash,
                    catalog_region_values,
                )
                if regional_distance is not None:
                    candidates.append((True, photo_id, regional_distance, file_path))
        scoring_ms += (time.perf_counter() - scoring_started) * 1000
        if progress_callback is not None and (
            row_index % _VISUAL_MATCH_PROGRESS_INTERVAL == 0
            or row_index == len(rows)
        ):
            progress_callback(row_index, len(rows))

    if metrics is not None:
        metrics["visual_fingerprint_rows"] = len(rows)
        metrics["visual_fingerprint_scan_ms"] = fingerprint_scan_ms
        metrics["visual_candidate_scoring_ms"] = scoring_ms
    sorting_started = time.perf_counter()
    ranked_candidates = sorted(
        candidates,
        key=lambda candidate: (candidate[0], candidate[2], candidate[3]),
    )
    if metrics is not None:
        metrics["visual_candidate_scoring_ms"] += (
            time.perf_counter() - sorting_started
        ) * 1000
        metrics["visual_ranked_candidates"] = len(ranked_candidates)
    verification_candidates = ranked_candidates[:_MAX_VISUAL_CANDIDATES_TO_VERIFY]
    photo_load_started = time.perf_counter()
    photos_by_id: dict[UUID, Photo] = {}
    if verification_candidates:
        photos_by_id = {
            photo.id: photo
            for photo in db.scalars(
                select(Photo).where(
                    Photo.id.in_(
                        [
                            photo_id
                            for _, photo_id, _, _ in verification_candidates
                        ]
                    )
                )
            ).all()
        }
    if metrics is not None:
        metrics["visual_candidate_photo_load_ms"] = (
            time.perf_counter() - photo_load_started
        ) * 1000
    verified = []
    verification_started = time.perf_counter()
    verification_count = len(verification_candidates)
    for _is_regional, photo_id, distance, _file_path in verification_candidates:
        photo = photos_by_id[photo_id]
        verification_path = library_preview_path(settings.preview_root, photo.id)
        try:
            if not verification_path.is_file():
                raise FileNotFoundError(
                    f"Library preview unavailable for candidate {photo.id}"
                )
            if images_are_geometric_matches(query_path, verification_path):
                verified.append((photo, distance))
        except (OSError, ValueError, rawpy.LibRawError) as error:
            logger.warning(
                "Could not verify visual candidate %s against %s: %s",
                query_path,
                verification_path,
                error,
            )
    if metrics is not None:
        metrics["geometric_verification_ms"] = (
            time.perf_counter() - verification_started
        ) * 1000
        metrics["geometric_verification_count"] = verification_count
        metrics["verified_candidates"] = len(verified)
    return verified[:5]


def _decode_storyboard_fingerprints(
    value: str | None,
) -> list[tuple[str, str, bool]] | None:
    if value is None:
        return None
    try:
        frames = json.loads(value)
        if not isinstance(frames, list) or len(frames) != VIDEO_MATCH_SAMPLE_COUNT:
            return None
        decoded = []
        for frame in frames:
            if not isinstance(frame, dict):
                return None
            visual_hash = frame.get("hash")
            color_hash = frame.get("color")
            informative = frame.get("informative")
            if (
                not isinstance(visual_hash, str)
                or not visual_hash
                or not isinstance(color_hash, str)
                or len(bytes.fromhex(color_hash)) != 24
                or not isinstance(informative, bool)
            ):
                return None
            visual_hash_values(visual_hash)
            decoded.append((visual_hash, color_hash, informative))
        return decoded
    except (TypeError, ValueError):
        logger.warning("Ignoring malformed video storyboard fingerprints")
        return None


def _video_storyboard_distance(
    query_value: str | None,
    catalog_value: str | None,
    query_duration_seconds: float | None = None,
    catalog_duration_seconds: float | None = None,
) -> tuple[int, int] | None:
    if (
        query_duration_seconds is not None
        and catalog_duration_seconds is not None
        and query_duration_seconds > 0
        and catalog_duration_seconds > 0
        and min(query_duration_seconds, catalog_duration_seconds)
        / max(query_duration_seconds, catalog_duration_seconds)
        < _MIN_VIDEO_DURATION_RATIO
    ):
        return None

    query_frames = _decode_storyboard_fingerprints(query_value)
    catalog_frames = _decode_storyboard_fingerprints(catalog_value)
    if query_frames is None or catalog_frames is None:
        return None

    distances = []
    for (query_hash, query_color, query_informative), (
        catalog_hash,
        catalog_color,
        catalog_informative,
    ) in zip(
        query_frames, catalog_frames, strict=True
    ):
        if not query_informative or not catalog_informative:
            continue
        distance = visual_hash_distance_values(
            visual_hash_values(query_hash),
            visual_hash_values(catalog_hash),
        )
        if (
            distance <= _MAX_VIDEO_FRAME_HASH_DISTANCE
            and visual_color_similarity(query_color, catalog_color)
            >= _MIN_VIDEO_FRAME_COLOR_SIMILARITY
        ):
            distances.append(distance)

    if len(distances) < _MIN_VIDEO_FRAME_SUPPORT:
        return None
    average_distance = sum(distances) / len(distances)
    if average_distance > _MAX_AVERAGE_VIDEO_FRAME_HASH_DISTANCE:
        return None
    return len(distances), round(average_distance)


def video_storyboard_fingerprints_current(value: str | None) -> bool:
    return _decode_storyboard_fingerprints(value) is not None


def _lock_match_photos(db, photo_ids: list[UUID]) -> dict[UUID, Photo]:
    if not photo_ids:
        return {}
    return {
        photo.id: photo
        for photo in db.scalars(
            select(Photo)
            .where(Photo.id.in_(set(photo_ids)))
            .with_for_update(read=True, of=Photo)
        ).all()
    }


@contextmanager
def _video_match_sample_paths(
    storyboard_paths: list[Path],
) -> Generator[list[Path], None, None]:
    if len(storyboard_paths) != VIDEO_FRAME_COUNT:
        raise ValueError(f"Expected {VIDEO_FRAME_COUNT} visible storyboard paths")
    with TemporaryDirectory(prefix="photo-master-video-samples-") as directory:
        temporary_root = Path(directory)
        preview_by_sample = dict(
            zip(VIDEO_MATCH_PREVIEW_SAMPLE_INDICES, storyboard_paths, strict=True)
        )
        sample_paths = [
            preview_by_sample.get(index, temporary_root / f"frame-{index}.jpg")
            for index in range(VIDEO_MATCH_SAMPLE_COUNT)
        ]
        yield sample_paths


def _video_visual_candidates(
    db,
    storyboard_fingerprints: str | None,
    metrics: dict[str, int | float] | None = None,
    progress_callback: Callable[[int, int], None] | None = None,
    query_duration_seconds: float | None = None,
) -> list[tuple[Photo, int]]:
    if _decode_storyboard_fingerprints(storyboard_fingerprints) is None:
        return []
    fingerprint_scan_started = time.perf_counter()
    rows = db.execute(
        select(
            Photo.id,
            Photo.file_path,
            Photo.video_duration_seconds,
            PhotoFingerprint.storyboard_fingerprints,
        )
        .join(PhotoFingerprint, PhotoFingerprint.photo_id == Photo.id)
        .where(
            Photo.is_video.is_(True),
            Photo.availability == "available",
            PhotoFingerprint.storyboard_fingerprints.is_not(None),
        )
    ).all()
    if progress_callback is not None:
        progress_callback(0, len(rows))
    if metrics is not None:
        metrics["visual_fingerprint_scan_ms"] = (
            time.perf_counter() - fingerprint_scan_started
        ) * 1000
        metrics["visual_fingerprint_rows"] = len(rows)

    scoring_started = time.perf_counter()
    ranked_candidates = []
    for row_index, (
        photo_id,
        file_path,
        catalog_duration_seconds,
        catalog_fingerprints,
    ) in enumerate(
        rows, start=1
    ):
        score = _video_storyboard_distance(
            storyboard_fingerprints,
            catalog_fingerprints,
            query_duration_seconds,
            catalog_duration_seconds,
        )
        if score is not None:
            support, distance = score
            ranked_candidates.append((-support, distance, file_path, photo_id))
        if progress_callback is not None and (
            row_index % _VISUAL_MATCH_PROGRESS_INTERVAL == 0
            or row_index == len(rows)
        ):
            progress_callback(row_index, len(rows))
    ranked_candidates.sort()
    if metrics is not None:
        metrics["visual_candidate_scoring_ms"] = (
            time.perf_counter() - scoring_started
        ) * 1000
        metrics["visual_ranked_candidates"] = len(ranked_candidates)

    candidate_rows = ranked_candidates[:_MAX_VIDEO_MATCH_RESULTS]
    photo_load_started = time.perf_counter()
    if candidate_rows:
        photos_by_id = {
            photo.id: photo
            for photo in db.scalars(
                select(Photo).where(
                    Photo.id.in_(
                        [photo_id for _, _, _, photo_id in candidate_rows]
                    )
                )
            ).all()
        }
    else:
        photos_by_id = {}
    if metrics is not None:
        metrics["visual_candidate_photo_load_ms"] = (
            time.perf_counter() - photo_load_started
        ) * 1000
    return [
        (photos_by_id[photo_id], distance)
        for _, distance, _, photo_id in candidate_rows
        if photo_id in photos_by_id
    ]


def _scan_exclusion_patterns(db, scan_type: str, scan_id: UUID) -> list[str]:
    snapshot = db.scalar(
        select(ScanExclusion).where(
            ScanExclusion.scan_type == scan_type,
            ScanExclusion.scan_id == scan_id,
        )
    )
    return snapshot.patterns.splitlines() if snapshot and snapshot.patterns else []


def _relative_catalog_path(path: str, root: Path) -> str | None:
    try:
        return Path(path).relative_to(root).as_posix()
    except ValueError:
        return None


def _unsupported_file_records(db, location: str) -> dict[str, UnsupportedFile]:
    return {
        record.relative_path: record
        for record in db.scalars(
            select(UnsupportedFile).where(UnsupportedFile.location == location)
        ).all()
    }


def _record_unsupported_file(
    db,
    records: dict[str, UnsupportedFile],
    *,
    location: str,
    relative_path: str,
    path: Path,
    file_stat: os.stat_result,
    scan_id: UUID,
) -> None:
    record = records.get(relative_path)
    if record is None:
        record = UnsupportedFile(location=location, relative_path=relative_path)
        records[relative_path] = record
        db.add(record)
    record.extension = path.suffix.lower() or None
    record.file_size = file_stat.st_size
    record.modified_ns = file_stat.st_mtime_ns
    record.last_seen_scan_id = scan_id


_SOURCE_COUNT_KEYS = (
    "cataloged_photos",
    "processing_incomplete",
    "preview_unavailable",
    "exact_fingerprint_missing",
    "visual_fingerprint_missing",
)


def _zero_source_counts() -> dict[str, int]:
    return {key: 0 for key in _SOURCE_COUNT_KEYS}


def _source_count_ancestors(relative_path: str) -> list[str]:
    folder_path = str(Path(relative_path).parent)
    if folder_path == ".":
        return [""]
    parts = folder_path.split("/")
    return ["/".join(parts[:index]) for index in range(len(parts), 0, -1)] + [""]


def _scan_source_count_row(db, scan_id: UUID, folder_path: str) -> ScanSourceCount:
    row = db.scalar(
        select(ScanSourceCount).where(
            ScanSourceCount.scan_id == scan_id,
            ScanSourceCount.folder_path == folder_path,
        )
    )
    if row is None:
        row = ScanSourceCount(
            scan_id=scan_id,
            folder_path=folder_path,
            counts=json.dumps(_zero_source_counts()),
            counts_known=False,
        )
        db.add(row)
        db.flush()
    return row


def _mark_scan_source_folder_known(
    db, scan_id: UUID, folder_path: str
) -> None:
    row = _scan_source_count_row(db, scan_id, folder_path)
    row.counts_known = True


def _add_source_counts(
    db, scan_id: UUID, relative_path: str, delta: dict[str, int]
) -> None:
    for folder_path in _source_count_ancestors(relative_path):
        row = _scan_source_count_row(db, scan_id, folder_path)
        counts = json.loads(row.counts)
        for key in _SOURCE_COUNT_KEYS:
            counts[key] = max(0, counts.get(key, 0) + delta.get(key, 0))
        row.counts = json.dumps(counts, separators=(",", ":"))


def _preserve_excluded_library_directory_counts(
    db, scan_id: UUID, relative_path: str
) -> None:
    if db.scalar(
        select(ScanSourceCount.id)
        .where(
            ScanSourceCount.scan_id == scan_id,
            ScanSourceCount.folder_path == "",
        )
        .with_for_update()
    ) is None:
        return
    summary = get_source_inventory_summary(
        control_redis,
        str(db.scalar(select(Scan.source_id).where(Scan.id == scan_id))),
    ) or {}
    folder_counts = summary.get("folder_counts") or {}
    prefix = f"{relative_path}/"
    for folder_path, counts in folder_counts.items():
        if folder_path == relative_path or folder_path.startswith(prefix):
            row = _scan_source_count_row(db, scan_id, folder_path)
            row.counts = json.dumps(counts, separators=(",", ":"))
            row.counts_known = True
    preserved_counts = folder_counts.get(relative_path) or _zero_source_counts()
    ancestors = _source_count_ancestors(f"{relative_path}/__count__")[1:]
    for folder_path in ancestors:
        row = _scan_source_count_row(db, scan_id, folder_path)
        counts = json.loads(row.counts)
        for key in _SOURCE_COUNT_KEYS:
            counts[key] = counts.get(key, 0) + preserved_counts.get(key, 0)
        row.counts = json.dumps(counts, separators=(",", ":"))


def _preserve_excluded_library_file_count(
    db, scan_id: UUID, relative_path: str, file_path: Path
) -> None:
    scan = db.get(Scan, scan_id)
    if scan is None:
        return
    photo = db.scalar(
        select(Photo).where(
            Photo.source_id == scan.source_id,
            Photo.file_path == str(file_path),
        )
    )
    if photo is not None:
        _apply_scan_photo_count_contribution(db, scan_id, photo, relative_path)


def _photo_source_count_contribution(db, photo: Photo) -> dict[str, int]:
    fingerprint = db.get(PhotoFingerprint, photo.id)
    return {
        "cataloged_photos": 1,
        "processing_incomplete": int(photo.processing_status != "complete"),
        "preview_unavailable": int(
            not library_preview_path(settings.preview_root, photo.id).is_file()
        ),
        "exact_fingerprint_missing": int(
            fingerprint is None or not fingerprint.sha256
        ),
        "visual_fingerprint_missing": int(
            not photo.is_video
            and (
                fingerprint is None
                or not fingerprint.visual_hash
                or not fingerprint.visual_color_hash
            )
        ),
    }


def _apply_scan_photo_count_contribution(
    db, scan_id: UUID, photo: Photo, relative_path: str
) -> None:
    if db.scalar(
        select(ScanSourceCount.id)
        .where(
            ScanSourceCount.scan_id == scan_id,
            ScanSourceCount.folder_path == "",
        )
        .with_for_update()
    ) is None:
        return
    contribution = db.scalar(
        select(ScanPhotoContribution).where(
            ScanPhotoContribution.scan_id == scan_id,
            ScanPhotoContribution.photo_id == photo.id,
        )
    )
    new_counts = _photo_source_count_contribution(db, photo)
    old_counts = json.loads(contribution.counts) if contribution else _zero_source_counts()
    old_path = contribution.relative_path if contribution else relative_path
    _add_source_counts(
        db,
        scan_id,
        old_path,
        {key: -value for key, value in old_counts.items()},
    )
    _add_source_counts(db, scan_id, relative_path, new_counts)
    if contribution is None:
        contribution = ScanPhotoContribution(
            scan_id=scan_id,
            photo_id=photo.id,
            relative_path=relative_path,
        )
        db.add(contribution)
    contribution.relative_path = relative_path
    contribution.counts = json.dumps(new_counts, separators=(",", ":"))


def _initialize_scan_source_counts(db, scan: Scan) -> None:
    existing = db.scalar(
        select(ScanSourceCount.id)
        .where(
            ScanSourceCount.scan_id == scan.id,
            ScanSourceCount.folder_path == "",
        )
        .limit(1)
    )
    if existing is not None:
        return

    summary = get_source_inventory_summary(control_redis, str(scan.source_id)) or {}
    source_counts = summary.get("source_counts") or _zero_source_counts()
    folder_counts = summary.get("folder_counts") or {}
    folder_names = summary.get("folders") or {}
    for folder_path, counts in folder_counts.items():
        db.add(
            ScanSourceCount(
                scan_id=scan.id,
                folder_path=folder_path,
                counts=json.dumps(counts),
                counts_known=True,
            )
        )
    root_counts = dict(source_counts)
    root_known = bool(summary.get("library_counts_known", False))
    scope_path = scan.scope_path or ""
    if not scope_path:
        root_counts = _zero_source_counts()
        for row in db.scalars(
            select(ScanSourceCount).where(ScanSourceCount.scan_id == scan.id)
        ):
            row.counts = json.dumps(_zero_source_counts())
            row.counts_known = True
        root_known = True
    else:
        scoped_counts = dict(folder_counts.get(scope_path) or _zero_source_counts())
        scope_prefix = f"{scope_path}/"
        for folder_path in folder_counts:
            if folder_path == scope_path or folder_path.startswith(scope_prefix):
                row = db.scalar(
                    select(ScanSourceCount).where(
                        ScanSourceCount.scan_id == scan.id,
                        ScanSourceCount.folder_path == folder_path,
                    )
                )
                if row is not None:
                    row.counts = json.dumps(_zero_source_counts())
                    row.counts_known = True
        scope_parts = scope_path.split("/")
        ancestors = [
            "/".join(scope_parts[:index])
            for index in range(len(scope_parts) - 1, -1, -1)
        ]
        for ancestor in ancestors:
            if ancestor == "":
                for key in _SOURCE_COUNT_KEYS:
                    root_counts[key] = max(
                        0, root_counts.get(key, 0) - scoped_counts.get(key, 0)
                    )
                continue
            row = _scan_source_count_row(db, scan.id, ancestor)
            counts = json.loads(row.counts)
            for key in _SOURCE_COUNT_KEYS:
                counts[key] = max(
                    0, counts.get(key, 0) - scoped_counts.get(key, 0)
                )
            row.counts = json.dumps(counts, separators=(",", ":"))
        row = _scan_source_count_row(db, scan.id, scope_path)
        row.counts = json.dumps(_zero_source_counts())
        row.counts_known = True
        for index in range(1, len(scope_path.split("/"))):
            folder_path = "/".join(scope_path.split("/")[:index])
            if folder_path not in folder_names:
                row = _scan_source_count_row(db, scan.id, folder_path)
                row.counts_known = False

    db.add(
        ScanSourceCount(
            scan_id=scan.id,
            folder_path="",
            counts=json.dumps(root_counts, separators=(",", ":")),
            counts_known=root_known,
        )
    )
    db.flush()


def _reconcile_unsupported_files(
    db,
    *,
    location: str,
    scan_id: UUID,
    records: dict[str, UnsupportedFile],
    patterns: list[str],
    scope_path: str | None = None,
) -> None:
    for record in records.values():
        if (
            _path_matches_prefix(record.relative_path, scope_path)
            if scope_path
            else True
        ) and is_excluded(record.relative_path, patterns):
            record.last_seen_scan_id = scan_id
    db.flush()
    stale_ids = [
        record.id
        for record in records.values()
        if (not scope_path or _path_matches_prefix(record.relative_path, scope_path))
        and not is_excluded(record.relative_path, patterns)
        and record.last_seen_scan_id != scan_id
    ]
    if not stale_ids:
        return
    for record in records.values():
        if record.id in stale_ids:
            record_unsupported_tombstone(db, record)
    db.execute(
        delete(UnsupportedFile).where(
            UnsupportedFile.location == location,
            UnsupportedFile.id.in_(stale_ids),
        )
    )


def _is_within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def _external_library_roots() -> tuple[Path, ...]:
    return tuple(
        Path(root).resolve()
        for root in (
            settings.photo_library_symlink_root,
            settings.photo_library_symlink_root_2,
        )
        if root
    )


def _resolve_library_symlink(
    link_path: Path, root: Path, external_roots: tuple[Path, ...]
) -> Path:
    try:
        target = link_path.resolve(strict=True)
    except OSError as error:
        raise OSError(f"Library symlink is unavailable: {link_path}: {error}") from error
    if not _is_within(target, root) and not any(
        _is_within(target, external_root) for external_root in external_roots
    ):
        raise OSError(
            f"Library symlink target is outside the configured library roots: {link_path}"
        )
    return target


def _configured_external_symlink_target(
    link_path: Path, external_roots: tuple[Path, ...]
) -> Path | None:
    try:
        link_target = Path(os.readlink(link_path))
        if not link_target.is_absolute():
            link_target = link_path.parent / link_target
        target = link_target.resolve()
    except OSError:
        return None
    if any(_is_within(target, external_root) for external_root in external_roots):
        return target
    return None


def _path_matches_prefix(path: str, prefix: str) -> bool:
    return path == prefix or path.startswith(f"{prefix}/")


def _preserve_library_prefixes(
    root: Path,
    scan_id: UUID,
    photo_records: list[Photo],
    unsupported_records: dict[str, UnsupportedFile],
    prefixes: set[str],
    patterns: list[str],
) -> None:
    for photo in photo_records:
        relative_path = _relative_catalog_path(photo.file_path, root)
        if (
            relative_path is not None
            and not is_excluded(relative_path, patterns)
            and any(_path_matches_prefix(relative_path, prefix) for prefix in prefixes)
        ):
            photo.last_seen_scan_id = scan_id
    for record in unsupported_records.values():
        if any(
            _path_matches_prefix(record.relative_path, prefix)
            for prefix in prefixes
        ):
            record.last_seen_scan_id = scan_id


def _record_library_external_path(db, scan_id: UUID, prefix: str) -> None:
    existing = db.scalar(
        select(ScanExternalPath.id).where(
            ScanExternalPath.scan_id == scan_id,
            ScanExternalPath.relative_path == prefix,
        )
    )
    if existing is None:
        db.add(ScanExternalPath(scan_id=scan_id, relative_path=prefix))


def _clear_scan_source_count_state(db, scan_id: UUID) -> None:
    db.execute(
        delete(ScanPhotoContribution).where(
            ScanPhotoContribution.scan_id == scan_id
        )
    )
    db.execute(
        delete(ScanSourceCount).where(ScanSourceCount.scan_id == scan_id)
    )
    db.execute(
        delete(ScanExternalPath).where(ScanExternalPath.scan_id == scan_id)
    )


def _preserve_library_prefix(db, root: Path, scan_id: UUID, prefix: str) -> None:
    scan = db.get(Scan, scan_id)
    if scan is None:
        return
    absolute_path = f"{root.as_posix().rstrip('/')}/{prefix}"
    absolute_prefix = f"{absolute_path}/"
    photos = db.scalars(
        select(Photo).where(
            Photo.source_id == scan.source_id,
            or_(
                Photo.file_path == absolute_path,
                func.substr(Photo.file_path, 1, len(absolute_prefix))
                == absolute_prefix,
            ),
        )
    ).all()
    for photo in photos:
        photo.last_seen_scan_id = scan_id
        relative_path = _relative_catalog_path(photo.file_path, root)
        if relative_path is not None:
            _apply_scan_photo_count_contribution(
                db, scan_id, photo, relative_path
            )
    relative_prefix = f"{prefix}/"
    db.execute(
        update(UnsupportedFile)
        .where(
            UnsupportedFile.location == "library",
            or_(
                UnsupportedFile.relative_path == prefix,
                func.substr(
                    UnsupportedFile.relative_path, 1, len(relative_prefix)
                )
                == relative_prefix,
            ),
        )
        .values(last_seen_scan_id=scan_id)
    )
    _record_library_external_path(db, scan_id, prefix)


def _queue_scan_item(
    db,
    *,
    scan_type: str,
    scan_id: UUID,
    item_kind: str,
    relative_path: str,
    file_path: str,
    resolved_path: str | None = None,
    photo_id: UUID | None = None,
) -> UUID:
    item = db.scalar(
        select(ScanItem).where(
            ScanItem.scan_type == scan_type,
            ScanItem.scan_id == scan_id,
            ScanItem.item_kind == item_kind,
            ScanItem.relative_path == relative_path,
        )
    )
    if item is None:
        item = ScanItem(
            scan_type=scan_type,
            scan_id=scan_id,
            item_kind=item_kind,
            relative_path=relative_path,
            file_path=file_path,
            resolved_path=resolved_path,
            photo_id=photo_id,
        )
        db.add(item)
        db.flush()
        scan_model = Scan if scan_type == "library" else InboxScan
        is_catalog_fingerprint = (
            scan_type == "inbox" and item_kind == "catalog_fingerprint"
        )
        counter_name = "catalog_photos_total" if is_catalog_fingerprint else "items_total"
        counter = getattr(scan_model, counter_name)
        db.execute(
            update(scan_model)
            .where(scan_model.id == scan_id)
            .values(**{counter_name: counter + 1})
        )
    else:
        if item.status in {"complete", "failed"}:
            return item.id
        item.file_path = file_path
        item.resolved_path = resolved_path
        item.photo_id = photo_id
    db.commit()
    try:
        if scan_type == "library":
            task = scan_library if item_kind == "directory" else process_library_item
        elif item_kind == "match":
            task = process_inbox_match
        else:
            task = process_inbox_item
        task_options = {}
        if scan_type == "inbox" and item_kind == "match":
            task_options["priority"] = INBOX_MATCH_PRIORITY
        elif (
            scan_type == "inbox"
            and item_kind == "file"
            and Path(file_path).suffix.lower() in VIDEO_EXTENSIONS
        ):
            task_options["queue"] = VIDEO_QUEUE
        if scan_type == "library" and item_kind == "directory":
            source_id = db.scalar(select(Scan.source_id).where(Scan.id == scan_id))
            task_args = [str(scan_id), str(source_id), str(item.id)]
        else:
            task_args = [str(item.id), str(scan_id)]
        task.apply_async(
            args=task_args,
            task_id=str(item.id),
            **task_options,
        )
    except Exception as error:
        item.status = "failed"
        item.error = f"Could not enqueue item: {error}"
        scan_model = Scan if scan_type == "library" else InboxScan
        if scan_type == "inbox" and item_kind == "catalog_fingerprint":
            values = {
                "catalog_photos_finished": scan_model.catalog_photos_finished + 1
            }
        else:
            values = {"items_finished": scan_model.items_finished + 1}
        values["items_failed"] = scan_model.items_failed + 1
        db.execute(update(scan_model).where(scan_model.id == scan_id).values(**values))
        db.commit()
        raise
    return item.id


def _queue_ready_inbox_matches(scan_id: UUID) -> None:
    with SessionLocal() as db:
        scan = db.scalar(
            select(InboxScan).where(InboxScan.id == scan_id).with_for_update()
        )
        if scan is None:
            return
        analyzed_items = db.execute(
            select(ScanItem, InboxItem.id)
            .join(
                InboxItem,
                and_(
                    InboxItem.scan_id == scan_id,
                    InboxItem.relative_path == ScanItem.relative_path,
                    InboxItem.status == "matching",
                ),
            )
            .where(
                ScanItem.scan_type == "inbox",
                ScanItem.scan_id == scan_id,
                ScanItem.item_kind == "file",
                ScanItem.status == "complete",
            )
        ).all()
        if not analyzed_items:
            return

        relative_paths = [item.relative_path for item, _ in analyzed_items]
        existing_paths = set(
            db.scalars(
                select(ScanItem.relative_path).where(
                    ScanItem.scan_type == "inbox",
                    ScanItem.scan_id == scan_id,
                    ScanItem.item_kind == "match",
                    ScanItem.relative_path.in_(relative_paths),
                )
            ).all()
        )
        match_items = []
        for analyzed_item, _inbox_item_id in analyzed_items:
            if analyzed_item.relative_path in existing_paths:
                continue
            match_items.append(
                ScanItem(
                    scan_type="inbox",
                    scan_id=scan_id,
                    item_kind="match",
                    relative_path=analyzed_item.relative_path,
                    file_path=analyzed_item.file_path,
                )
            )
        if not match_items:
            return

        db.add_all(match_items)
        scan.items_total += len(match_items)
        db.commit()
        queued = [
            (item.id, item.scan_id, item.relative_path)
            for item in match_items
        ]

    for item_id, queued_scan_id, relative_path in queued:
        try:
            process_inbox_match.apply_async(
                args=[str(item_id), str(queued_scan_id)],
                task_id=str(item_id),
                priority=INBOX_MATCH_PRIORITY,
            )
        except Exception as error:
            with SessionLocal() as db:
                inbox_item = db.scalar(
                    select(InboxItem).where(
                        InboxItem.scan_id == queued_scan_id,
                        InboxItem.relative_path == relative_path,
                    )
                )
                if inbox_item is not None:
                    inbox_item.status = "match_failed"
                    inbox_item.error = truncate_error_message(
                        f"Could not enqueue Library match: {error}"
                    )
                    db.commit()
            _finish_scan_item(item_id, error)


def _finish_scan_item(item_id: UUID, error: Exception | None = None) -> None:
    with SessionLocal() as db:
        item = db.scalar(
            select(ScanItem).where(ScanItem.id == item_id).with_for_update()
        )
        if item is None or item.status in {"complete", "failed"}:
            return
        item.status = "failed" if error else "complete"
        item.error = truncate_error_message(str(error)) if error else None
        scan_model = Scan if item.scan_type == "library" else InboxScan
        if error and item.scan_type == "library":
            scan = db.get(Scan, item.scan_id)
            if scan is not None and not scan.error:
                scan.error = item.error
        if item.scan_type == "inbox" and item.item_kind == "catalog_fingerprint":
            values = {
                "catalog_photos_finished": scan_model.catalog_photos_finished + 1
            }
        else:
            values = {"items_finished": scan_model.items_finished + 1}
        if error:
            values["items_failed"] = scan_model.items_failed + 1
        db.execute(
            update(scan_model)
            .where(scan_model.id == item.scan_id)
            .values(**values)
        )
        if item.scan_type == "library" and item.item_kind == "directory":
            pending_directories = db.scalar(
                select(func.count())
                .select_from(ScanItem)
                .where(
                    ScanItem.scan_type == "library",
                    ScanItem.scan_id == item.scan_id,
                    ScanItem.item_kind == "directory",
                    ScanItem.status.in_(("queued", "processing")),
                )
            ) or 0
            if pending_directories == 0:
                db.execute(
                    update(Scan)
                    .where(Scan.id == item.scan_id)
                    .values(traversal_complete=True)
                )
        db.commit()
    if item.scan_type == "library":
        _finalize_library_scan(item.scan_id)
    elif item.scan_type == "inbox":
        _queue_ready_inbox_matches(item.scan_id)
        _finalize_inbox_scan(item.scan_id)


def _finalize_library_scan(scan_id: UUID) -> None:
    with SessionLocal() as db:
        scan = db.scalar(select(Scan).where(Scan.id == scan_id).with_for_update())
        if scan is None or not scan.traversal_complete:
            return
        if scan.items_finished < scan.items_total:
            return
        if scan.status in {"completed", "partial", "failed", "confirm_empty"}:
            return
        source = db.get(Source, scan.source_id)
        if source is None:
            scan.status = "failed"
            scan.error = "Library scan source no longer exists"
            scan.finished_at = utc_now()
            _clear_scan_source_count_state(db, scan_id)
            db.commit()
            return
        if scan.items_failed:
            scan.status = "failed"
            scan.error = scan.error or f"{scan.items_failed} library item task(s) failed"
            source.status = "error"
            scan.finished_at = utc_now()
            _clear_scan_source_count_state(db, scan_id)
            db.commit()
            mark_source_inventory_stale(
                control_redis,
                [scan.scope_path] if scan.scope_path else None,
            )
            return
        root = settings.photo_root.resolve()
        patterns = _scan_exclusion_patterns(db, "library", scan_id)
        preserved_external_paths = []
        for external_path in db.scalars(
            select(ScanExternalPath).where(ScanExternalPath.scan_id == scan_id)
        ).all():
            prefix = f"{external_path.relative_path}/"
            scanned_files = db.scalar(
                select(func.count())
                .select_from(ScanItem)
                .where(
                    ScanItem.scan_type == "library",
                    ScanItem.scan_id == scan_id,
                    ScanItem.item_kind == "file",
                    ScanItem.relative_path.startswith(prefix),
                )
            ) or 0
            if not scanned_files:
                _preserve_library_prefix(
                    db, root, scan_id, external_path.relative_path
                )
                preserved_external_paths.append(external_path.relative_path)
        if preserved_external_paths:
            warning = (
                "Partial library scan. Could not verify external library paths: "
                + ", ".join(sorted(preserved_external_paths))
                + ". Existing catalog and unsupported-file entries under those paths "
                "were preserved; run another scan when the paths are available."
            )
            scan.warning = f"{scan.warning}; {warning}" if scan.warning else warning
        photos = db.scalars(select(Photo).where(Photo.source_id == source.id)).all()
        previous_photo_count = sum(
            1
            for photo in photos
            if (
                (relative := _relative_catalog_path(photo.file_path, root)) is None
                and scan.scope_path is None
            )
            or (
                relative is not None
                and (not scan.scope_path or _path_matches_prefix(relative, scan.scope_path))
                and not is_excluded(relative, patterns)
                and photo.last_seen_scan_id != scan_id
            )
        )
        for photo in photos:
            relative = _relative_catalog_path(photo.file_path, root)
            if (
                relative is not None
                and (not scan.scope_path or _path_matches_prefix(relative, scan.scope_path))
                and is_excluded(relative, patterns)
            ):
                photo.last_seen_scan_id = scan_id
        if scan.discovered_files == 0 and previous_photo_count > 0:
            if scan.scope_path is None:
                source.status = "error"
            scan.status = "failed"
            scan.error = (
                "No supported photos were found. The source may be unavailable; "
                "catalog entries were left unchanged."
            )
            scan.finished_at = utc_now()
            _clear_scan_source_count_state(db, scan_id)
            db.commit()
            return
        stale_photos = [
            photo.id
            for photo in photos
            if (
                (
                    (relative := _relative_catalog_path(photo.file_path, root)) is None
                    and scan.scope_path is None
                )
                or (
                    relative is not None
                    and (not scan.scope_path or _path_matches_prefix(relative, scan.scope_path))
                    and not is_excluded(relative, patterns)
                )
            )
            and photo.last_seen_scan_id != scan_id
        ]
        if stale_photos:
            db.execute(
                update(Photo)
                .where(Photo.id.in_(stale_photos))
                .values(availability="missing", sync_verification_pending=False)
            )
        records = _unsupported_file_records(db, "library")
        _reconcile_unsupported_files(
            db,
            location="library",
            scan_id=scan_id,
            records=records,
            patterns=patterns,
            scope_path=scan.scope_path,
        )
        source.last_scan_at = utc_now()
        source.status = "error" if scan.warning else "online"
        all_jobs_finished = scan.jobs_finished >= scan.jobs_total
        scan.status = (
            "failed"
            if scan.error
            else "queued"
            if not all_jobs_finished
            else "partial"
            if scan.warning
            else "completed"
        )
        if scan.status in {"failed", "completed", "partial"}:
            scan.finished_at = utc_now()
            _clear_scan_source_count_state(db, scan_id)
        db.commit()
        mark_source_inventory_stale(
            control_redis, [scan.scope_path] if scan.scope_path else None
        )


def _finalize_inbox_scan(scan_id: UUID) -> None:
    with SessionLocal() as db:
        scan = db.scalar(select(InboxScan).where(InboxScan.id == scan_id).with_for_update())
        if scan is None or not scan.traversal_complete:
            return
        if scan.items_finished < scan.items_total:
            return
        status_counts = dict(
            db.execute(
                select(InboxItem.status, func.count())
                .where(InboxItem.scan_id == scan_id)
                .group_by(InboxItem.status)
            ).all()
        )
        scan.total_items = sum(status_counts.values())
        scan.exact_matches = status_counts.get("exact_duplicate", 0)
        scan.possible_matches = status_counts.get("possible_match", 0)
        scan.unmatched = status_counts.get("unmatched", 0)
        scan.damaged = status_counts.get("damaged", 0)
        if scan.status in {"completed", "failed"}:
            db.commit()
            return
        if scan.items_failed:
            scan.status = "failed"
            scan.error = scan.error or f"{scan.items_failed} inbox item task(s) failed"
        else:
            records = _unsupported_file_records(db, "inbox")
            patterns = _scan_exclusion_patterns(db, "inbox", scan_id)
            _reconcile_unsupported_files(
                db,
                location="inbox",
                scan_id=scan_id,
                records=records,
                patterns=patterns,
            )
            scan.status = "completed"
        scan.finished_at = utc_now()
        db.commit()


@celery_app.task(bind=True, name="app.scan_library", max_retries=None)
@_serialize_traversal
def scan_library(
    self, scan_id: str, source_id: str, directory_item_id: str | None = None
) -> None:
    scan_uuid = UUID(scan_id)
    source_uuid = UUID(source_id)
    root = settings.photo_root.resolve()
    external_roots = _external_library_roots()
    _set_active_task_stage(self.request.id or scan_id, self, "Scanning library files")

    with SessionLocal() as db:
        scan = db.get(Scan, scan_uuid)
        source = db.get(Source, source_uuid)
        if scan is None or source is None:
            raise ValueError(f"Scan {scan_id} or source {source_id} no longer exists")
        patterns = _scan_exclusion_patterns(db, "library", scan_uuid)
        if directory_item_id is None:
            scope_path = scan.scope_path
            scan_root = root.joinpath(*Path(scope_path).parts) if scope_path else root
            directory_relative_path = scope_path or ""
        else:
            directory_item = db.scalar(
                select(ScanItem)
                .where(ScanItem.id == UUID(directory_item_id))
                .with_for_update()
            )
            if (
                directory_item is None
                or directory_item.scan_id != scan_uuid
                or directory_item.item_kind != "directory"
            ):
                raise ValueError(f"Library directory item {directory_item_id} no longer exists")
            if directory_item.status in {"complete", "failed"}:
                return
            if _workers_are_paused():
                if directory_item.status != "queued":
                    directory_item.status = "queued"
                    db.commit()
                raise self.retry(countdown=5)
            if (
                directory_item.status == "processing"
                and not (self.request.delivery_info or {}).get("redelivered", False)
            ):
                return
            directory_item.status = "processing"
            db.commit()
            scope_path = scan.scope_path
            scan_root = Path(directory_item.file_path)
            directory_relative_path = directory_item.relative_path

    try:
        resolved_scan_root = scan_root.resolve(strict=True)
    except OSError as error:
        resolved_scan_root = None
        scan_root_error = error
    else:
        scan_root_error = None
    if resolved_scan_root is not None and not (
        _is_within(resolved_scan_root, root)
        or any(_is_within(resolved_scan_root, external_root) for external_root in external_roots)
    ):
        scan_root_error = OSError(
            f"Library folder resolves outside configured roots: {scan_root}"
        )
    if (
        directory_item_id is not None
        and resolved_scan_root is not None
        and directory_item.resolved_path
        and Path(directory_item.resolved_path) != resolved_scan_root
    ):
        scan_root_error = OSError(
            f"Library folder target changed during scan: {scan_root}"
        )
    if scan_root_error is not None or resolved_scan_root is None or not resolved_scan_root.is_dir():
        external_path_unavailable = bool(
            directory_item_id is not None
            and _configured_external_symlink_target(scan_root, external_roots)
        )
        with SessionLocal() as db:
            scan = db.get(Scan, scan_uuid)
            source = db.get(Source, source_uuid)
            if scan and source:
                if scope_path is None and directory_item_id is None:
                    source.status = "offline"
                elif directory_item_id is not None:
                    source.status = "error"
                if directory_item_id is None:
                    scan.status = "failed"
                    scan.error = f"Photo folder is unavailable: {scan_root}"
                    scan.finished_at = utc_now()
                    db.commit()
                else:
                    if external_path_unavailable:
                        _preserve_library_prefix(
                            db, root, scan_uuid, directory_relative_path
                        )
                        scan.warning = (
                            "Partial library scan. Could not verify external library paths: "
                            f"{directory_relative_path}. Existing catalog and unsupported-file "
                            "entries under that path were preserved; run another scan when "
                            "the path is available."
                        )
                        source.status = "error"
                        db.commit()
                    else:
                        db.commit()
                    _finish_scan_item(
                        UUID(directory_item_id),
                        None
                        if external_path_unavailable
                        else OSError(f"Photo folder is unavailable: {scan_root}"),
                    )
        return

    if directory_item_id is None:
        with SessionLocal() as db:
            scan = db.get(Scan, scan_uuid)
            source = db.get(Source, source_uuid)
            if scan is None or source is None:
                raise ValueError(f"Scan {scan_id} or source {source_id} no longer exists")
            scan.status = "scanning"
            source.root_path = str(root)
            _initialize_scan_source_counts(db, scan)
            db.commit()
            _queue_scan_item(
                db,
                scan_type="library",
                scan_id=scan_uuid,
                item_kind="directory",
                relative_path=directory_relative_path,
                file_path=str(scan_root),
                resolved_path=str(resolved_scan_root),
            )
        return

    try:
        with SessionLocal() as db:
            scan = db.get(Scan, scan_uuid)
            source = db.get(Source, source_uuid)
            if scan is None or source is None:
                raise ValueError(f"Scan {scan_id} or source {source_id} no longer exists")
            directory_item = db.get(ScanItem, UUID(directory_item_id))
            if directory_item is None:
                raise ValueError(f"Library directory item {directory_item_id} no longer exists")
            directory_relative_path = directory_item.relative_path
            _mark_scan_source_folder_known(
                db, scan_uuid, directory_relative_path
            )
            unavailable_paths: set[str] = set()

            def report_unavailable_link(link_path: Path) -> bool:
                target = _configured_external_symlink_target(link_path, external_roots)
                if target is None:
                    return False
                relative_link = link_path.relative_to(root).as_posix()
                unavailable_paths.add(relative_link)
                _preserve_library_prefix(db, root, scan_uuid, relative_link)
                return True

            with os.scandir(scan_root) as entries:
                for entry in entries:
                    path = Path(entry.path)
                    relative_path = path.relative_to(root).as_posix()
                    if is_excluded(relative_path, patterns):
                        if entry.is_dir(follow_symlinks=False) or entry.is_symlink():
                            _preserve_excluded_library_directory_counts(
                                db, scan_uuid, relative_path
                            )
                        if not entry.is_dir(follow_symlinks=False):
                            _preserve_excluded_library_file_count(
                                db, scan_uuid, relative_path, path
                            )
                        continue
                    target = path
                    if entry.is_symlink():
                        try:
                            target = _resolve_library_symlink(
                                path, root, external_roots
                            )
                            target_stat = target.stat()
                        except OSError:
                            if report_unavailable_link(path):
                                continue
                            raise
                    else:
                        target_stat = entry.stat(follow_symlinks=False)

                    is_directory = stat_module.S_ISDIR(target_stat.st_mode)
                    if is_excluded(
                        relative_path, patterns, is_directory=is_directory
                    ):
                        if is_directory:
                            _preserve_excluded_library_directory_counts(
                                db, scan_uuid, relative_path
                            )
                        else:
                            _preserve_excluded_library_file_count(
                                db, scan_uuid, relative_path, path
                            )
                        continue

                    if is_directory:
                        resolved_target = target.resolve(strict=True)
                        if resolved_target == resolved_scan_root or _is_within(
                            resolved_scan_root, resolved_target
                        ):
                            continue
                        existing_target = db.scalar(
                            select(ScanItem.id).where(
                                ScanItem.scan_type == "library",
                                ScanItem.scan_id == scan_uuid,
                                ScanItem.item_kind == "directory",
                                ScanItem.resolved_path == str(resolved_target),
                            )
                        )
                        if existing_target is not None:
                            continue
                        if entry.is_symlink() and any(
                            _is_within(resolved_target, external_root)
                            for external_root in external_roots
                        ):
                            _record_library_external_path(
                                db, scan_uuid, relative_path
                            )
                        _queue_scan_item(
                            db,
                            scan_type="library",
                            scan_id=scan_uuid,
                            item_kind="directory",
                            relative_path=relative_path,
                            file_path=str(path),
                            resolved_path=str(resolved_target),
                        )
                        continue

                    if not stat_module.S_ISREG(target_stat.st_mode):
                        if entry.is_symlink():
                            raise OSError(
                                f"Library symlink is not a regular file: {path}"
                            )
                        continue

                    existing_file = db.scalar(
                        select(ScanItem.id).where(
                            ScanItem.scan_type == "library",
                            ScanItem.scan_id == scan_uuid,
                            ScanItem.item_kind == "file",
                            ScanItem.relative_path == relative_path,
                        )
                    )
                    _queue_scan_item(
                        db,
                        scan_type="library",
                        scan_id=scan_uuid,
                        item_kind="file",
                        relative_path=relative_path,
                        file_path=str(path),
                    )
                    if (
                        existing_file is None
                        and path.suffix.lower() in SUPPORTED_EXTENSIONS
                    ):
                        db.execute(
                            update(Scan)
                            .where(Scan.id == scan_uuid)
                            .values(discovered_files=Scan.discovered_files + 1)
                        )
                    discovered_files = db.scalar(
                        select(Scan.discovered_files).where(Scan.id == scan_uuid)
                    ) or 0
                    _update_active_task(
                        self.request.id or scan_id,
                        self,
                        current_path=str(path),
                        library_files_discovered=discovered_files,
                    )

            if unavailable_paths:
                warning = (
                    "Partial library scan. Could not verify external library paths: "
                    + ", ".join(sorted(unavailable_paths))
                    + ". Existing catalog and unsupported-file entries under those paths "
                    "were preserved; run another scan when the paths are available."
                )
                scan.warning = (
                    f"{scan.warning}; {warning}" if scan.warning else warning
                )
                source.status = "error"
            queued_photo_jobs = db.scalar(
                select(func.count())
                .select_from(PhotoJob)
                .where(PhotoJob.scan_id == scan_uuid)
            ) or 0
            discovered_files = db.scalar(
                select(Scan.discovered_files).where(Scan.id == scan_uuid)
            ) or 0
            _update_active_task(
                self.request.id or scan_id,
                self,
                current_path="",
                library_files_discovered=discovered_files,
                library_jobs_queued=queued_photo_jobs,
            )
            scan.status = "scanning"
            db.commit()
            _finish_scan_item(UUID(directory_item_id))
    except OSError as error:
        if directory_item_id is not None:
            preserved_prefix = None
            with SessionLocal() as db:
                item = db.get(ScanItem, UUID(directory_item_id))
                if item is not None:
                    preserved_prefix = next(
                        iter(
                            sorted(
                                (
                                    external_path.relative_path
                                    for external_path in db.scalars(
                                        select(ScanExternalPath).where(
                                            ScanExternalPath.scan_id == scan_uuid
                                        )
                                    ).all()
                                    if _path_matches_prefix(
                                        item.relative_path,
                                        external_path.relative_path,
                                    )
                                ),
                                key=len,
                                reverse=True,
                            )
                        ),
                        None,
                    )
                    if preserved_prefix is not None:
                        _preserve_library_prefix(
                            db, root, scan_uuid, preserved_prefix
                        )
                        scan = db.get(Scan, scan_uuid)
                        source = db.get(Source, source_uuid)
                        if scan is not None and source is not None:
                            warning = (
                                "Partial library scan. Could not verify external library paths: "
                                f"{preserved_prefix}. Existing catalog and unsupported-file "
                                "entries under that path were preserved; run another scan when "
                                "the path is available."
                            )
                            if not scan.warning or preserved_prefix not in scan.warning:
                                scan.warning = (
                                    f"{scan.warning}; {warning}"
                                    if scan.warning
                                    else warning
                                )
                            source.status = "error"
                            db.commit()
            if preserved_prefix is not None:
                _finish_scan_item(UUID(directory_item_id))
                return
            _finish_scan_item(UUID(directory_item_id), error)
            return
        with SessionLocal() as db:
            scan = db.get(Scan, scan_uuid)
            source = db.get(Source, source_uuid)
            if scan and source:
                source.status = "error"
                scan.status = "failed"
                scan.error = f"Folder scan was incomplete; missing-file reconciliation was skipped: {error}"
                scan.finished_at = utc_now()
                _clear_scan_source_count_state(db, scan_uuid)
                db.commit()
        mark_source_inventory_stale(
            control_redis, [scope_path] if scope_path else None
        )
    except Exception as error:
        if directory_item_id is not None:
            _finish_scan_item(UUID(directory_item_id), error)
            raise
        with SessionLocal() as db:
            scan = db.get(Scan, scan_uuid)
            if scan:
                scan.status = "failed"
                scan.error = truncate_error_message(str(error))
                scan.finished_at = utc_now()
                _clear_scan_source_count_state(db, scan_uuid)
                db.commit()
        mark_source_inventory_stale(
            control_redis, [scope_path] if scope_path else None
        )
        raise


@celery_app.task(bind=True, name="app.process_library_item", max_retries=None)
def process_library_item(self, item_id: str, scan_id: str) -> None:
    item_uuid = UUID(item_id)
    with SessionLocal() as db:
        item = db.scalar(
            select(ScanItem)
            .where(ScanItem.id == item_uuid)
            .with_for_update()
        )
        if item is None:
            raise ValueError(f"Library item {item_id} no longer exists")
        if item.status in {"complete", "failed"}:
            return
        if _workers_are_paused():
            if item.status != "queued":
                item.status = "queued"
                db.commit()
            raise self.retry(countdown=5)
        if (
            item.status == "processing"
            and not (self.request.delivery_info or {}).get("redelivered", False)
        ):
            return
        item.status = "processing"
        db.commit()
        scan = db.get(Scan, item.scan_id)
        if scan is None:
            raise ValueError(f"Library scan for item {item_id} no longer exists")
        source_id = scan.source_id
        scan_id = scan.id
        path = Path(item.file_path)
        relative_path = item.relative_path
        patterns = _scan_exclusion_patterns(db, "library", scan_id)

    try:
        _set_active_task_stage(item_id, self, "Inspecting library file")
        _update_active_task(
            item_id, self, current_path=str(path), scan_id=str(scan_id)
        )
        if is_excluded(relative_path, patterns):
            _finish_scan_item(item_uuid)
            return
        resolved = path.resolve(strict=True)
        root = settings.photo_root.resolve()
        external_roots = _external_library_roots()
        if not _is_within(resolved, root) and not any(
            _is_within(resolved, external_root) for external_root in external_roots
        ):
            raise OSError(f"Library file is outside configured roots: {path}")
        file_stat = resolved.stat()
        if not stat_module.S_ISREG(file_stat.st_mode):
            raise OSError(f"Library path is not a regular file: {path}")

        with SessionLocal() as db:
            item = db.get(ScanItem, item_uuid)
            scan = db.get(Scan, scan_id)
            if item is None or scan is None:
                raise ValueError(f"Library item {item_id} or scan no longer exists")
            if resolved.suffix.lower() not in SUPPORTED_EXTENSIONS:
                records = {record.relative_path: record for record in db.scalars(
                    select(UnsupportedFile).where(UnsupportedFile.location == "library")
                ).all()}
                _record_unsupported_file(
                    db,
                    records,
                    location="library",
                    relative_path=relative_path,
                    path=resolved,
                    file_stat=file_stat,
                    scan_id=scan_id,
                )
                db.commit()
            else:
                modified_at = datetime.fromtimestamp(file_stat.st_mtime, timezone.utc)
                is_video = is_video_path(resolved)
                photo = db.scalar(
                    select(Photo).where(
                        Photo.source_id == scan.source_id,
                        Photo.file_path == str(path),
                    )
                )
                is_new = photo is None
                if photo is None:
                    photo = Photo(
                        id=uuid4(),
                        source_id=scan.source_id,
                        file_path=str(path),
                        file_name=path.name,
                    )
                    db.add(photo)
                    db.flush()
                fingerprint = db.get(PhotoFingerprint, photo.id)
                has_visual_index = db.scalar(
                    select(PhotoVisualBucket.photo_id)
                    .where(PhotoVisualBucket.photo_id == photo.id)
                    .limit(1)
                ) is not None
                fingerprint_stale = (
                    fingerprint is None
                    or fingerprint.file_size != file_stat.st_size
                    or fingerprint.modified_ns != file_stat.st_mtime_ns
                    or (
                        not is_video
                        and (
                            fingerprint.visual_hash is None
                            or fingerprint.visual_color_hash is None
                            or fingerprint.visual_region_hashes is None
                            or not has_visual_index
                        )
                    )
                    or (
                        is_video
                        and not video_storyboard_fingerprints_current(
                            fingerprint.storyboard_fingerprints
                        )
                    )
                )
                video_previews_missing = is_video and (
                    photo.video_frame_count != VIDEO_FRAME_COUNT
                    or any(
                        not storyboard_preview_path(
                            settings.preview_root, photo.id, frame_index
                        ).is_file()
                        for frame_index in range(VIDEO_FRAME_COUNT)
                    )
                )
                changed = (
                    is_new
                    or photo.is_video != is_video
                    or photo.file_size != file_stat.st_size
                    or photo.modified_at != modified_at
                    or fingerprint_stale
                    or video_previews_missing
                    or not photo.thumbnail_path
                    or not library_preview_path(
                        settings.preview_root, photo.id
                    ).is_file()
                )
                photo.file_name = path.name
                photo.file_size = file_stat.st_size
                photo.modified_at = modified_at
                photo.is_video = is_video
                photo.availability = "available"
                photo.sync_verification_pending = False
                photo.sync_verification_peer_id = None
                photo.last_seen_scan_id = scan_id
                if changed:
                    photo.processing_error = None
                    photo.processing_status = "queued"
                _apply_scan_photo_count_contribution(
                    db, scan_id, photo, relative_path
                )
                if changed:
                    job = db.scalar(
                        select(PhotoJob).where(
                            PhotoJob.scan_id == scan_id,
                            PhotoJob.photo_id == photo.id,
                        )
                    )
                    if job is None:
                        job = PhotoJob(id=uuid4(), scan_id=scan_id, photo_id=photo.id)
                        db.add(job)
                        jobs_total = db.execute(
                            update(Scan)
                            .where(Scan.id == scan_id)
                            .values(jobs_total=Scan.jobs_total + 1)
                            .returning(Scan.jobs_total)
                        ).scalar_one()
                        db.commit()
                        _update_active_task(
                            item_id,
                            self,
                            current_path=str(path),
                            library_jobs_queued=jobs_total,
                        )
                        try:
                            enqueue_photo_job(job, photo)
                        except Exception as error:
                            with SessionLocal() as failed_db:
                                failed_job = failed_db.get(PhotoJob, job.id)
                                failed_photo = failed_db.get(Photo, photo.id)
                                failed_scan = failed_db.get(Scan, scan_id)
                                if failed_job:
                                    failed_job.status = "failed"
                                    failed_job.error = str(error)
                                if failed_photo:
                                    failed_photo.processing_status = "failed"
                                    failed_photo.processing_error = str(error)
                                    _apply_scan_photo_count_contribution(
                                        failed_db,
                                        scan_id,
                                        failed_photo,
                                        relative_path,
                                    )
                                if failed_scan:
                                    failed_scan.error = (
                                        f"Could not enqueue {path.name}: {error}"
                                    )
                                    failed_scan.jobs_finished += 1
                                failed_db.commit()
                            raise
                    else:
                        db.commit()
                else:
                    db.commit()
        _finish_scan_item(item_uuid)
    except Exception as error:
        _finish_scan_item(item_uuid, error)
        raise


@celery_app.task(bind=True, name="app.scan_inbox", max_retries=None)
@_serialize_traversal
def scan_inbox(self, scan_id: str) -> None:
    scan_uuid = UUID(scan_id)
    inbox_root = settings.inbox_root.resolve()
    _set_active_task_stage(self.request.id or scan_id, self, "Scanning inbox files")

    with SessionLocal() as db:
        scan = db.get(InboxScan, scan_uuid)
        if scan is None:
            raise ValueError(f"Inbox scan {scan_id} no longer exists")
        patterns = _scan_exclusion_patterns(db, "inbox", scan_uuid)
        scan.status = "scanning"
        db.commit()

        if not inbox_root.is_dir():
            scan.status = "failed"
            scan.error = f"Inbox folder is unavailable: {inbox_root}"
            scan.finished_at = utc_now()
            db.commit()
            return

    def on_walk_error(error: OSError) -> None:
        raise error

    try:
        _set_active_task_stage(self.request.id or scan_id, self, "Scanning inbox files")
        _update_active_task(
            self.request.id or scan_id,
            self,
            current_path="",
            inbox_items_checked=0,
            inbox_exact_matches=0,
            inbox_possible_matches=0,
            inbox_unmatched=0,
            inbox_damaged=0,
        )
        with SessionLocal() as db:
            scan = db.get(InboxScan, scan_uuid)
            if scan is None:
                raise ValueError(f"Inbox scan {scan_id} no longer exists")
            unsupported_records = _unsupported_file_records(db, "inbox")
            for directory, dirnames, filenames in os.walk(
                inbox_root, topdown=True, onerror=on_walk_error
            ):
                directory_path = Path(directory)
                if directory_path != inbox_root:
                    relative_directory = directory_path.relative_to(inbox_root).as_posix()
                    if is_excluded(relative_directory, patterns, is_directory=True):
                        dirnames[:] = []
                        continue
                dirnames[:] = [
                    dirname
                    for dirname in dirnames
                    if not is_excluded(
                        (directory_path / dirname).relative_to(inbox_root).as_posix(),
                        patterns,
                        is_directory=True,
                    )
                ]
                for filename in filenames:
                    path = Path(directory) / filename
                    relative_path = path.relative_to(inbox_root).as_posix()
                    if is_excluded(relative_path, patterns):
                        continue
                    if path.suffix.lower() not in SUPPORTED_EXTENSIONS:
                        try:
                            file_stat = path.lstat()
                        except OSError:
                            continue
                        if path.is_symlink() or not stat_module.S_ISREG(file_stat.st_mode):
                            continue
                    _update_active_task(
                        self.request.id or scan_id,
                        self,
                        current_path=str(path),
                        inbox_items_checked=scan.items_total,
                        inbox_exact_matches=scan.exact_matches,
                        inbox_possible_matches=scan.possible_matches,
                        inbox_unmatched=scan.unmatched,
                        inbox_damaged=scan.damaged,
                    )
                    _queue_scan_item(
                        db,
                        scan_type="inbox",
                        scan_id=scan_uuid,
                        item_kind="file",
                        relative_path=relative_path,
                        file_path=str(path),
                    )

            _update_active_task(
                self.request.id or scan_id,
                self,
                current_path="",
                inbox_items_checked=scan.items_finished,
                inbox_exact_matches=scan.exact_matches,
                inbox_possible_matches=scan.possible_matches,
                inbox_unmatched=scan.unmatched,
                inbox_damaged=scan.damaged,
            )
            scan.traversal_complete = True
            scan.status = "scanning"
            db.commit()
        _finalize_inbox_scan(scan_uuid)
        with SessionLocal() as db:
            completed_scan = db.get(InboxScan, scan_uuid)
            if completed_scan:
                _update_active_task(
                    self.request.id or scan_id,
                    self,
                    current_path="",
                    inbox_items_checked=completed_scan.total_items,
                    inbox_exact_matches=completed_scan.exact_matches,
                    inbox_possible_matches=completed_scan.possible_matches,
                    inbox_unmatched=completed_scan.unmatched,
                    inbox_damaged=completed_scan.damaged,
                )
    except Exception as error:
        with SessionLocal() as db:
            scan = db.get(InboxScan, scan_uuid)
            if scan:
                scan.status = "failed"
                scan.error = str(error)
                scan.finished_at = utc_now()
                db.commit()
        raise


@celery_app.task(bind=True, name="app.process_inbox_item", max_retries=None)
def process_inbox_item(self, item_id: str, scan_id_text: str) -> None:
    item_uuid = UUID(item_id)
    with SessionLocal() as db:
        scan_item = db.get(ScanItem, item_uuid)
        if scan_item is None:
            raise ValueError(f"Inbox file task {item_id} no longer exists")
        if scan_item.status in {"complete", "failed"}:
            return
        if _workers_are_paused():
            if scan_item.status != "queued":
                scan_item.status = "queued"
                db.commit()
            raise self.retry(countdown=5)
        scan_item.status = "processing"
        item_kind = scan_item.item_kind
        db.commit()
        scan_id = scan_item.scan_id
        path = Path(scan_item.file_path)
        relative_path = scan_item.relative_path
        item_kind = scan_item.item_kind
        patterns = _scan_exclusion_patterns(db, "inbox", scan_id)

    try:
        if item_kind == "catalog_fingerprint":
            logger.info(
                "Skipping legacy Inbox catalog fingerprint task %s; "
                "Inbox scans use stored Library fingerprints",
                item_id,
            )
            _finish_scan_item(item_uuid)
            return

        _set_active_task_stage(item_id, self, "Analyzing inbox file")
        _update_active_task(item_id, self, current_path=str(path), scan_id=scan_id_text)
        if is_excluded(relative_path, patterns):
            _finish_scan_item(item_uuid)
            return
        inbox_root = settings.inbox_root.resolve()
        resolved_path = path.resolve(strict=True)
        resolved_path.relative_to(inbox_root)
        file_stat = resolved_path.stat()
        if not stat_module.S_ISREG(file_stat.st_mode):
            raise OSError("Not a regular file inside the inbox")

        with SessionLocal() as db:
            scan_item = db.get(ScanItem, item_uuid)
            if scan_item is None:
                raise ValueError(f"Inbox file task {item_id} no longer exists")
            if resolved_path.suffix.lower() not in SUPPORTED_EXTENSIONS:
                records = {
                    record.relative_path: record
                    for record in db.scalars(
                        select(UnsupportedFile).where(UnsupportedFile.location == "inbox")
                    ).all()
                }
                _record_unsupported_file(
                    db,
                    records,
                    location="inbox",
                    relative_path=relative_path,
                    path=resolved_path,
                    file_stat=file_stat,
                    scan_id=scan_id,
                )
                db.commit()
            else:
                is_video = is_video_path(resolved_path)
                inbox_item = db.scalar(
                    select(InboxItem).where(InboxItem.relative_path == relative_path)
                )
                if inbox_item is None:
                    inbox_item = InboxItem(
                        scan_id=scan_id,
                        relative_path=relative_path,
                        file_name=path.name,
                    )
                    db.add(inbox_item)
                    db.flush()
                inbox_item.scan_id = scan_id
                inbox_item.file_name = path.name
                inbox_item.is_video = is_video
                inbox_item.video_duration_seconds = None
                inbox_item.video_codec = None
                inbox_item.video_frame_count = 0
                inbox_item.error = None
                inbox_item.sha256 = None
                inbox_item.visual_hash = None
                inbox_item.visual_color_hash = None
                inbox_item.visual_region_hashes = None
                inbox_item.storyboard_fingerprints = None
                inbox_item.status = "processing"
                db.execute(
                    delete(InboxMatch).where(InboxMatch.inbox_item_id == inbox_item.id)
                )
                thumbnail_path = inbox_preview_path(
                    settings.preview_root, inbox_item.id
                )
                storyboard_paths = [
                    inbox_storyboard_preview_path(
                        settings.preview_root, inbox_item.id, frame_index
                    )
                    for frame_index in range(VIDEO_FRAME_COUNT)
                ]
                try:
                    inbox_item.file_size = file_stat.st_size
                    inbox_item.modified_ns = file_stat.st_mtime_ns
                    inbox_item.sha256 = _sha256_file(resolved_path)
                    if is_video:
                        with _video_match_sample_paths(storyboard_paths) as sample_paths:
                            metadata = analyze_video(
                                resolved_path,
                                thumbnail_path,
                                storyboard_paths,
                                fingerprint_destinations=sample_paths,
                            )
                            fingerprints = storyboard_visual_fingerprints(sample_paths)
                        inbox_item.visual_hash = None
                        inbox_item.visual_color_hash = None
                        inbox_item.visual_region_hashes = None
                        inbox_item.storyboard_fingerprints = json.dumps(fingerprints)
                    else:
                        (
                            metadata,
                            inbox_item.visual_hash,
                            inbox_item.visual_color_hash,
                            region_hashes,
                        ) = analyze_photo(resolved_path, thumbnail_path)
                        inbox_item.visual_region_hashes = json.dumps(region_hashes)
                        inbox_item.storyboard_fingerprints = None
                    final_stat = resolved_path.stat()
                    if (final_stat.st_size, final_stat.st_mtime_ns) != (
                        file_stat.st_size,
                        file_stat.st_mtime_ns,
                    ):
                        raise OSError("File changed while it was being analyzed")
                    for key, value in metadata.items():
                        setattr(inbox_item, key, value)
                    inbox_item.thumbnail_path = str(thumbnail_path)
                    inbox_item.status = "matching"
                    inbox_item.error = None
                except Exception as error:
                    for preview_path in storyboard_paths:
                        preview_path.unlink(missing_ok=True)
                    inbox_item.thumbnail_path = None
                    inbox_item.visual_hash = None
                    inbox_item.visual_color_hash = None
                    inbox_item.visual_region_hashes = None
                    inbox_item.storyboard_fingerprints = None
                    inbox_item.status = "damaged"
                    inbox_item.error = truncate_error_message(
                        f"Image could not be analyzed: {error}"
                    )
                    for key in (
                        "captured_at",
                        "camera_make",
                        "camera_model",
                        "lens_model",
                        "width",
                        "height",
                        "latitude",
                        "longitude",
                    ):
                        setattr(inbox_item, key, None)
                db.commit()
        _finish_scan_item(item_uuid)
    except Retry:
        raise
    except Exception as error:
        _finish_scan_item(item_uuid, error)
        raise


@celery_app.task(bind=True, name="app.process_inbox_match", max_retries=None)
def process_inbox_match(self, item_id: str, scan_id_text: str) -> None:
    item_uuid = UUID(item_id)
    with SessionLocal() as db:
        scan_item = db.get(ScanItem, item_uuid)
        if scan_item is None:
            raise ValueError(f"Inbox match task {item_id} no longer exists")
        if scan_item.status in {"complete", "failed"}:
            return
        if _workers_are_paused():
            if scan_item.status != "queued":
                scan_item.status = "queued"
                db.commit()
            raise self.retry(countdown=5)
        scan_item.status = "processing"
        db.commit()
        scan_id = scan_item.scan_id
        relative_path = scan_item.relative_path
        item_kind = scan_item.item_kind
        path = Path(scan_item.file_path)

    try:
        match_started = time.perf_counter()
        _set_active_task_stage(item_id, self, "Matching against Library")
        _update_active_task(
            item_id, self, current_path=str(path), scan_id=scan_id_text
        )
        with SessionLocal() as db:
            scan = db.get(InboxScan, scan_id)
            if scan is None:
                raise ValueError(f"Inbox scan for match task {item_id} no longer exists")
            inbox_item = db.scalar(
                select(InboxItem).where(
                    InboxItem.scan_id == scan_id,
                    InboxItem.relative_path == relative_path,
                )
            )
            if inbox_item is None:
                raise ValueError(f"Analyzed Inbox item {relative_path} no longer exists")
            if inbox_item.status != "matching":
                raise ValueError(
                    f"Inbox item {relative_path} is not ready for matching"
                )

            inbox_root = settings.inbox_root.resolve()
            resolved_path = path.resolve(strict=True)
            resolved_path.relative_to(inbox_root)
            file_stat = resolved_path.stat()
            if not stat_module.S_ISREG(file_stat.st_mode):
                raise OSError("Not a regular file inside the inbox")
            if (file_stat.st_size, file_stat.st_mtime_ns) != (
                inbox_item.file_size,
                inbox_item.modified_ns,
            ):
                raise OSError("Inbox file changed after it was analyzed")

            db.execute(
                delete(InboxMatch).where(InboxMatch.inbox_item_id == inbox_item.id)
            )
            exact_lookup_started = time.perf_counter()
            exact_photo_ids = list(
                db.scalars(
                    select(PhotoFingerprint.photo_id)
                    .join(Photo, Photo.id == PhotoFingerprint.photo_id)
                    .where(
                        PhotoFingerprint.sha256 == inbox_item.sha256,
                        Photo.availability == "available",
                    )
                ).all()
            )
            locked_exact_photos = _lock_match_photos(db, exact_photo_ids)
            exact_photo_ids = [
                photo_id
                for photo_id in exact_photo_ids
                if photo_id in locked_exact_photos
            ]
            match_metrics: dict[str, int | float] = {
                "exact_lookup_ms": (
                    time.perf_counter() - exact_lookup_started
                )
                * 1000,
                "exact_matches": len(exact_photo_ids),
            }

            def report_candidate_progress(checked: int, total: int) -> None:
                _update_active_task(
                    item_id,
                    self,
                    stage="Scoring Library candidates",
                    inbox_visual_candidates_checked=checked,
                    inbox_visual_candidates_total=total,
                )

            if exact_photo_ids:
                inbox_item.status = "exact_duplicate"
                db.add_all(
                    InboxMatch(
                        inbox_item_id=inbox_item.id,
                        photo_id=matched_photo_id,
                        match_type="exact",
                    )
                    for matched_photo_id in exact_photo_ids
                )
            else:
                if inbox_item.is_video:
                    storyboard_fingerprints = inbox_item.storyboard_fingerprints
                    if not video_storyboard_fingerprints_current(
                        storyboard_fingerprints
                    ):
                        _set_active_task_stage(
                            item_id, self, "Refreshing Inbox video fingerprints"
                        )
                        storyboard_paths = [
                            inbox_storyboard_preview_path(
                                settings.preview_root, inbox_item.id, frame_index
                            )
                            for frame_index in range(VIDEO_FRAME_COUNT)
                        ]
                        settings.preview_root.mkdir(parents=True, exist_ok=True)
                        with TemporaryDirectory(
                            prefix="photo-master-inbox-refresh-",
                            dir=settings.preview_root,
                        ) as directory:
                            temporary_storyboard_paths = [
                                Path(directory) / f"frame-{frame_index}.jpg"
                                for frame_index in range(VIDEO_FRAME_COUNT)
                            ]
                            with _video_match_sample_paths(
                                temporary_storyboard_paths
                            ) as sample_paths:
                                refreshed_metadata = analyze_video(
                                    resolved_path,
                                    temporary_storyboard_paths[0],
                                    temporary_storyboard_paths,
                                    fingerprint_destinations=sample_paths,
                                )
                                storyboard_fingerprints = json.dumps(
                                    storyboard_visual_fingerprints(sample_paths)
                                )
                            final_stat = resolved_path.stat()
                            if (final_stat.st_size, final_stat.st_mtime_ns) != (
                                inbox_item.file_size,
                                inbox_item.modified_ns,
                            ):
                                raise OSError(
                                    "Inbox video changed while it was reanalyzed"
                                )
                            for temporary_path, storyboard_path in zip(
                                temporary_storyboard_paths,
                                storyboard_paths,
                                strict=True,
                            ):
                                storyboard_path.parent.mkdir(
                                    parents=True, exist_ok=True
                                )
                                temporary_path.replace(storyboard_path)
                        for key, value in refreshed_metadata.items():
                            setattr(inbox_item, key, value)
                        inbox_item.storyboard_fingerprints = storyboard_fingerprints
                        inbox_item.thumbnail_path = str(
                            inbox_preview_path(settings.preview_root, inbox_item.id)
                        )
                    _set_active_task_stage(
                        item_id, self, "Retrieving Library video candidates"
                    )
                    candidates = _video_visual_candidates(
                        db,
                        storyboard_fingerprints,
                        match_metrics,
                        report_candidate_progress,
                        query_duration_seconds=inbox_item.video_duration_seconds,
                    )
                else:
                    _set_active_task_stage(
                        item_id, self, "Retrieving Library photo candidates"
                    )
                    candidates = (
                        _visual_candidates(
                            db,
                            inbox_item.visual_hash,
                            inbox_item.visual_color_hash,
                            _decode_region_hashes(inbox_item.visual_region_hashes),
                            resolved_path,
                            match_metrics,
                            report_candidate_progress,
                        )
                        if inbox_item.visual_hash and inbox_item.visual_color_hash
                        else []
                    )
                locked_candidates = _lock_match_photos(
                    db, [photo.id for photo, _distance in candidates]
                )
                candidates = [
                    (locked_candidates[photo.id], distance)
                    for photo, distance in candidates
                    if photo.id in locked_candidates
                ]
                inbox_item.status = "possible_match" if candidates else "unmatched"
                db.add_all(
                    InboxMatch(
                        inbox_item_id=inbox_item.id,
                        photo_id=photo.id,
                        match_type="visual",
                        distance=distance,
                    )
                    for photo, distance in candidates
                )
            inbox_item.error = None
            db.commit()
            match_metrics["total_match_ms"] = (
                time.perf_counter() - match_started
            ) * 1000
            log_match_metrics = (
                logger.info
                if match_metrics["total_match_ms"] >= 1000
                else logger.debug
            )
            log_match_metrics(
                "Inbox match performance item=%s status=%s total_ms=%.1f "
                "exact_lookup_ms=%.1f exact_matches=%d visual_scan_ms=%.1f "
                "visual_fingerprints=%d visual_scoring_ms=%.1f "
                "ranked=%d photo_load_ms=%.1f "
                "geometric_ms=%.1f geometric_checked=%d verified=%d",
                item_id,
                inbox_item.status,
                match_metrics["total_match_ms"],
                match_metrics["exact_lookup_ms"],
                match_metrics["exact_matches"],
                match_metrics.get("visual_fingerprint_scan_ms", 0),
                match_metrics.get("visual_fingerprint_rows", 0),
                match_metrics.get("visual_candidate_scoring_ms", 0),
                match_metrics.get("visual_ranked_candidates", 0),
                match_metrics.get("visual_candidate_photo_load_ms", 0),
                match_metrics.get("geometric_verification_ms", 0),
                match_metrics.get("geometric_verification_count", 0),
                match_metrics.get("verified_candidates", 0),
            )
        _finish_scan_item(item_uuid)
    except Retry:
        raise
    except Exception as error:
        with SessionLocal() as db:
            inbox_item = db.scalar(
                select(InboxItem).where(
                    InboxItem.scan_id == scan_id,
                    InboxItem.relative_path == relative_path,
                )
            )
            if inbox_item is not None:
                if item_kind == "match_retry":
                    match_types = set(
                        db.scalars(
                            select(InboxMatch.match_type).where(
                                InboxMatch.inbox_item_id == inbox_item.id
                            )
                        ).all()
                    )
                    inbox_item.status = (
                        "exact_duplicate"
                        if "exact" in match_types
                        else "possible_match"
                        if "visual" in match_types
                        else "unmatched"
                    )
                else:
                    inbox_item.status = "match_failed"
                inbox_item.error = truncate_error_message(
                    f"Could not match against Library: {error}"
                )
                db.commit()
        _finish_scan_item(item_uuid, error)
        raise


@celery_app.task(bind=True, name="app.process_photo", max_retries=None)
def process_photo(self, job_id: str) -> None:
    job_uuid = UUID(job_id)
    with SessionLocal() as db:
        job = db.scalar(
            select(PhotoJob).where(PhotoJob.id == job_uuid).with_for_update()
        )
        if job is None:
            raise ValueError(f"Photo job {job_id} no longer exists")
        if job.status in {"complete", "failed"}:
            return
        photo = db.get(Photo, job.photo_id)
        scan = db.get(Scan, job.scan_id)
        if photo is None or scan is None:
            raise ValueError(f"Photo or scan for job {job_id} no longer exists")
        if _workers_are_paused():
            has_processing_state = (
                job.status == "processing" or photo.processing_status == "processing"
            )
            if has_processing_state:
                if job.status == "processing":
                    job.status = "queued"
                if photo.processing_status == "processing":
                    photo.processing_status = "queued"
                db.commit()
            raise self.retry(countdown=5)
        job.status = "processing"
        photo.processing_status = "processing"
        db.commit()
        photo_id = photo.id
        photo_path = Path(photo.file_path)
        relative_photo_path = _relative_catalog_path(
            photo.file_path, settings.photo_root.resolve()
        )
        thumbnail_path = library_preview_path(settings.preview_root, photo.id)
        is_video = photo.is_video
        storyboard_paths = [
            storyboard_preview_path(settings.preview_root, photo.id, frame_index)
            for frame_index in range(VIDEO_FRAME_COUNT)
        ]

    try:
        initial_stat = photo_path.stat()
        _set_active_task_stage(
            job_id,
            self,
            "Reading video metadata and generating storyboard"
            if is_video
            else "Reading metadata and generating preview",
        )
        if is_video:
            with _video_match_sample_paths(storyboard_paths) as sample_paths:
                metadata = analyze_video(
                    photo_path,
                    thumbnail_path,
                    storyboard_paths,
                    fingerprint_destinations=sample_paths,
                )
                storyboard_fingerprints = json.dumps(
                    storyboard_visual_fingerprints(sample_paths)
                )
            visual_hash = None
            visual_color_hash = None
            region_hashes: list[str] = []
        else:
            (
                metadata,
                visual_hash,
                visual_color_hash,
                region_hashes,
            ) = analyze_photo(photo_path, thumbnail_path)
            storyboard_fingerprints = None
        sha256 = _sha256_file(photo_path)
        final_stat = photo_path.stat()
        if (initial_stat.st_size, initial_stat.st_mtime_ns) != (
            final_stat.st_size,
            final_stat.st_mtime_ns,
        ):
            raise OSError("Photo changed while it was being processed")
    except Exception as error:
        with SessionLocal() as db:
            job = db.get(PhotoJob, job_uuid)
            if job is None:
                raise
            photo = db.get(Photo, job.photo_id)
            scan_id = job.scan_id
            job.status = "failed"
            job.error = str(error)
            if photo:
                photo.processing_status = "failed"
                photo.processing_error = str(error)
                if relative_photo_path is not None:
                    _apply_scan_photo_count_contribution(
                        db, scan_id, photo, relative_photo_path
                    )
                if is_video:
                    fingerprint = db.get(PhotoFingerprint, photo.id)
                    if fingerprint is not None:
                        fingerprint.storyboard_fingerprints = None
            if is_video:
                for preview_path in storyboard_paths:
                    preview_path.unlink(missing_ok=True)
            can_finish_scan = and_(
                Scan.status.not_in(("failed", "completed", "partial", "confirm_empty")),
                Scan.error.is_(None),
                Scan.traversal_complete.is_(True),
                Scan.items_finished >= Scan.items_total,
                Scan.items_failed == 0,
                Scan.jobs_finished + 1 >= Scan.jobs_total,
            )
            progress = db.execute(
                update(Scan)
                .where(Scan.id == scan_id)
                .values(
                    jobs_finished=Scan.jobs_finished + 1,
                    warning=func.coalesce(
                        Scan.warning,
                        truncate_error_message(f"Photo processing failed: {error}"),
                    ),
                    status=case(
                        (can_finish_scan, "partial"),
                        else_=Scan.status,
                    ),
                    finished_at=case(
                        (can_finish_scan, utc_now()),
                        else_=Scan.finished_at,
                    ),
                )
                .returning(Scan.jobs_total, Scan.jobs_finished, Scan.status)
            ).one_or_none()
            if progress and progress.jobs_total and progress.jobs_finished >= progress.jobs_total:
                invalidate_summary = True
            else:
                invalidate_summary = False
            if progress and progress.status in {"failed", "completed", "partial"}:
                _clear_scan_source_count_state(db, scan_id)
            db.commit()
        if invalidate_summary:
            mark_source_inventory_stale(
                control_redis,
                [relative_photo_path] if relative_photo_path else None,
            )
        raise

    _set_active_task_stage(job_id, self, "Saving catalog details")
    with SessionLocal() as db:
        photo = db.get(Photo, photo_id)
        job = db.get(PhotoJob, job_uuid)
        scan = db.get(Scan, job.scan_id) if job else None
        if photo is None or job is None or scan is None:
            raise ValueError(f"Photo, job, or scan for job {job_id} no longer exists")
        for key, value in metadata.items():
            setattr(photo, key, value)
        photo.file_size = final_stat.st_size
        photo.is_video = is_video
        photo.video_duration_seconds = metadata["video_duration_seconds"] if is_video else None
        photo.video_codec = metadata["video_codec"] if is_video else None
        photo.video_frame_count = metadata["video_frame_count"] if is_video else 0
        photo.modified_at = datetime.fromtimestamp(final_stat.st_mtime, timezone.utc)
        photo.availability = "available"
        photo.sync_verification_pending = False
        photo.sync_verification_peer_id = None
        fingerprint = db.get(PhotoFingerprint, photo_id)
        if fingerprint is None:
            fingerprint = PhotoFingerprint(
                photo_id=photo_id,
                file_size=final_stat.st_size,
                modified_ns=final_stat.st_mtime_ns,
                sha256=sha256,
                visual_hash=visual_hash,
                visual_color_hash=visual_color_hash,
                visual_region_hashes=(
                    None if is_video else json.dumps(region_hashes)
                ),
                storyboard_fingerprints=storyboard_fingerprints,
            )
            db.add(fingerprint)
        else:
            fingerprint.file_size = final_stat.st_size
            fingerprint.modified_ns = final_stat.st_mtime_ns
            fingerprint.sha256 = sha256
            fingerprint.visual_hash = visual_hash
            fingerprint.visual_color_hash = visual_color_hash
            fingerprint.visual_region_hashes = (
                None if is_video else json.dumps(region_hashes)
            )
            fingerprint.storyboard_fingerprints = storyboard_fingerprints
        if is_video:
            db.execute(delete(PhotoVisualBucket).where(PhotoVisualBucket.photo_id == photo_id))
            db.execute(
                delete(PhotoVisualRegionBucket).where(
                    PhotoVisualRegionBucket.photo_id == photo_id
                )
            )
        else:
            _index_visual_fingerprint(db, photo_id, visual_hash, region_hashes)
        photo.thumbnail_path = str(thumbnail_path)
        photo.processing_status = "complete"
        photo.processing_error = None
        job.status = "complete"
        if relative_photo_path is not None:
            _apply_scan_photo_count_contribution(
                db, scan.id, photo, relative_photo_path
            )
        progress = db.execute(
            update(Scan)
            .where(Scan.id == scan.id)
            .values(jobs_finished=Scan.jobs_finished + 1)
            .returning(Scan.jobs_total, Scan.jobs_finished, Scan.status)
        ).one()
        if (
            progress.status != "scanning"
            and progress.jobs_total
            and progress.jobs_finished >= progress.jobs_total
        ):
            db.refresh(scan)
            scan.status = (
                "failed"
                if scan.error
                else "partial"
                if scan.warning
                else "completed"
            )
            scan.finished_at = utc_now()
            _clear_scan_source_count_state(db, scan.id)
            invalidate_summary = True
        else:
            invalidate_summary = False
        db.commit()
    if invalidate_summary:
        mark_source_inventory_stale(
            control_redis,
            [relative_photo_path] if relative_photo_path else None,
        )
