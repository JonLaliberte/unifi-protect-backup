"""Purge regression tests."""

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from dateutil.relativedelta import relativedelta

from tests.test_ignore_event import make_event
from unifi_protect_backup import Purge, VideoUploader
from unifi_protect_backup.unifi_protect_backup_core import create_database
from unifi_protect_backup.utils import BackupLocks, VideoQueue

NOW = datetime.now(timezone.utc)
OLD = NOW - timedelta(days=3)
TARGET = Path("fixture:/shared.mp4")


@pytest.fixture
async def db(tmp_path):
    """Use the app schema and foreign keys."""
    connection = await create_database(str(tmp_path / "events.sqlite"))
    try:
        await connection.execute("PRAGMA foreign_keys = ON")
        yield connection
    finally:
        await connection.close()


def _uploader(db, locks):
    return VideoUploader(None, VideoQueue(1024), "fixture:/", "", "", db, False, locks)


def _event(event_id, end=OLD):
    return make_event().model_copy(update={"id": event_id, "start": end - timedelta(seconds=1), "end": end})


async def _purge_once(db, monkeypatch, locks):
    monkeypatch.setattr("unifi_protect_backup.purge.tidy_empty_dirs", AsyncMock())
    monkeypatch.setattr("unifi_protect_backup.purge.wait_until", AsyncMock(side_effect=asyncio.CancelledError))
    with pytest.raises(asyncio.CancelledError):
        await Purge(db, relativedelta(days=1), "fixture:/", None, locks=locks).start()


async def _upload_one(worker, monkeypatch, clip, target, upload=None, ready=None):
    async def path(_):
        if ready is not None:
            ready.set()
        return target

    monkeypatch.setattr(worker, "_generate_file_path", path)
    monkeypatch.setattr(worker, "_upload_video", upload if upload is not None else AsyncMock())
    monkeypatch.setattr(worker.upload_queue, "get", AsyncMock(side_effect=[(clip, b"video"), asyncio.CancelledError]))
    with pytest.raises(asyncio.CancelledError):
        await worker.start()


async def test_save_during_purge(db, monkeypatch):
    """A clip saved during deletion waits until the next pass."""
    locks = BackupLocks()
    worker = _uploader(db, locks)
    await worker._update_database(_event("anchor"), TARGET)
    padding = [(f"padding{i}", OLD.timestamp()) for i in range(64)]
    await db.executemany("INSERT INTO events(id, end) VALUES (?, ?)", padding)
    await db.commit()

    async def delete(target, _):
        if target == str(TARGET):
            await asyncio.wait_for(_upload_one(worker, monkeypatch, _event("new"), Path("fixture:/new.mp4")), 3)

    monkeypatch.setattr("unifi_protect_backup.purge.delete_file", delete)
    await _purge_once(db, monkeypatch, locks)
    assert await db.execute_fetchall("SELECT id FROM events") == [("new",)]
    assert await db.execute_fetchall("SELECT id FROM backups") == [("new",)]


async def test_failed_upload_releases_path(db, monkeypatch):
    """Release the path even if the upload raises."""
    locks = BackupLocks()
    await _upload_one(_uploader(db, locks), monkeypatch, _event("failed"), TARGET, AsyncMock(side_effect=OSError))
    assert not locks.destinations


async def test_partly_recorded_upload_survives(db, monkeypatch):
    """Purge cannot delete a clip between its event and backup inserts."""
    writing, finish = asyncio.Event(), asyncio.Event()

    class WriteLock(asyncio.Lock):
        async def acquire(self):
            if self.locked():
                finish.set()
            return await super().acquire()

    locks = BackupLocks(write=WriteLock())
    delete = AsyncMock()
    monkeypatch.setattr("unifi_protect_backup.purge.delete_file", delete)
    execute = db.execute

    async def delay_backup(sql, *args):
        writing.set()
        await finish.wait()
        return await execute(sql, *args)

    monkeypatch.setattr(
        db,
        "execute",
        lambda sql, *args: delay_backup(sql, *args) if sql.startswith("INSERT INTO backups") else execute(sql, *args),
    )
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(_upload_one(_uploader(db, locks), monkeypatch, _event("new"), TARGET))
        await asyncio.wait_for(writing.wait(), 3)
        await asyncio.wait_for(_purge_once(db, monkeypatch, locks), 3)
        finish.set()
    delete.assert_not_awaited()
    assert await db.execute_fetchall("SELECT id FROM backups") == [("new",)]


async def test_upload_waits_only_for_delete_of_same_path(db, monkeypatch):
    """Serialize matching uploads and let unrelated uploads proceed."""
    locks = BackupLocks()
    await _uploader(db, locks)._update_database(_event("expired"), TARGET)
    deleting, finish, uploading, commit = (asyncio.Event() for _ in range(4))
    uploads = []

    async def delete(target, _):
        deleting.set()
        await finish.wait()

    async def upload(_data, destination, _args):
        uploads.append(destination)
        uploading.set()
        await commit.wait()

    monkeypatch.setattr("unifi_protect_backup.purge.delete_file", delete)
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        tasks.create_task(_purge_once(db, monkeypatch, locks))
        await deleting.wait()
        for name in ("new", "next"):
            ready = asyncio.Event()
            tasks.create_task(_upload_one(_uploader(db, locks), monkeypatch, _event(name, NOW), TARGET, upload, ready))
            await ready.wait()
        await _upload_one(_uploader(db, locks), monkeypatch, _event("other", NOW), Path("fixture:/other.mp4"))
        assert not uploads
        finish.set()
        await uploading.wait()
        assert len(uploads) == 1
        commit.set()
    assert await db.execute_fetchall("SELECT id FROM backups ORDER BY id") == [("new",), ("next",), ("other",)]


async def test_purge_skips_path_with_upload_in_flight(db, monkeypatch):
    """Skip an upload which starts after the purge snapshot."""
    locks = BackupLocks()
    worker = _uploader(db, locks)
    await worker._update_database(_event("anchor"), Path("fixture:/anchor.mp4"))
    await worker._update_database(_event("expired"), TARGET)
    ready, release = asyncio.Event(), asyncio.Event()
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:

        async def delete(target, _):
            if target != str(TARGET):
                job = _upload_one(worker, monkeypatch, _event("live", NOW), TARGET, lambda *_: release.wait(), ready)
                tasks.create_task(job)
                await ready.wait()

        remove = AsyncMock(side_effect=delete)
        monkeypatch.setattr("unifi_protect_backup.purge.delete_file", remove)
        await _purge_once(db, monkeypatch, locks)
        release.set()
    remove.assert_awaited_once()
    assert await db.execute_fetchall("SELECT id FROM backups ORDER BY id") == [("expired",), ("live",)]
