"""Purge regression tests."""

import asyncio
import json
import shlex
from datetime import datetime, timedelta, timezone
from os import name as os_name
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


@pytest.mark.parametrize("busy", [False, True], ids=["not-in-snapshot", "path-in-use"])
async def test_save_during_purge(db, monkeypatch, busy):
    """Defer a new expired clip or a destination currently being uploaded."""
    locks = BackupLocks()
    worker = _uploader(db, locks)
    anchor = Path("fixture:/anchor.mp4")
    await worker._update_database(_event("anchor"), anchor)
    await worker._update_database(_event("expired"), TARGET)
    await db.executemany("INSERT INTO events(id, end) VALUES (?, ?)", [(f"pad{i}", OLD.timestamp()) for i in range(64)])
    await db.commit()
    ready, release = asyncio.Event(), asyncio.Event()
    upload = (lambda *_: release.wait()) if busy else None
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:

        async def delete(_, target):
            if target == str(anchor):
                clip = _event("new", NOW if busy else OLD)
                path = TARGET if busy else Path("fixture:/new.mp4")
                job = tasks.create_task(_upload_one(worker, monkeypatch, clip, path, upload, ready))
                await (ready.wait() if busy else job)
            return True

        monkeypatch.setattr(Purge, "_delete_file", delete)
        await _purge_once(db, monkeypatch, locks)
        release.set()
    expected = [("expired",), ("new",)] if busy else [("new",)]
    assert await db.execute_fetchall("SELECT id FROM events ORDER BY id") == expected
    assert await db.execute_fetchall("SELECT id FROM backups ORDER BY id") == expected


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
    monkeypatch.setattr(Purge, "_delete_file", delete)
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

    async def delete(_, target):
        deleting.set()
        await finish.wait()
        return True

    async def upload(_data, destination, _args):
        uploads.append(destination)
        uploading.set()
        await commit.wait()

    monkeypatch.setattr(Purge, "_delete_file", delete)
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


@pytest.mark.parametrize(
    "before,code,after,gone,remote,options",
    [
        (["clip.mp4"], 0, 3, True, "fixture" if os_name == "nt" else "fixture:/budget%5", ""),
        (["clip.mp4"], 0, ["clip.mp4"], False, "fixture", "--dry-run"),
        (["sibling\nclip.mp4/"], None, None, True, "fixture", ""),
        ([], None, None, False, "fixture", ""),
        (3, None, None, False, "fixture", ""),
        (["clip.mp4/", "clip.mp4"], None, None, False, "fixture", "--max-depth 1"),
        (["clip.mp4", "clip.mp4/"], None, None, False, "fixture", ""),
        (["folder"], None, None, False, "fixture", ""),
        (["clip.mp4"], 0, ["folder"], False, "fixture", ""),
        (["clip.mp4"], 1, None, False, "fixture", ""),
        (["clip.mp4"], 0, 4, False, "fixture", ""),
        (["clip.mp4"], 0, [], True, "other", "--config fixture.conf --stats 0"),
        (["sibling"], None, None, False, "other", ""),
        (["sibling"], None, None, False, "fixture", "--exclude '*.mp4'"),
        (None, None, None, False, "fixture:/Budget%5%" if os_name == "nt" else "fixture:/Budget$5", ""),
        (None, None, None, False, "fixture:/Budget!" if os_name == "nt" else r"fixture:/Budget\$5", ""),
    ],
)
async def test_parent_verifies_absence(db, monkeypatch, before, code, after, gone, remote, options):
    """Verify both listings and deletion use the same configured destination."""
    parent = Path(remote if ":" in remote else f"{remote}:/folder")
    listing = ["lsjson", "--no-modtime", "--no-mimetype", str(parent)]

    def response(entries):
        if isinstance(entries, int):
            return entries, "", ""
        return 0, json.dumps([{"Name": n.rstrip("/"), "IsDir": n.endswith("/")} for n in entries]), ""

    delete = ["delete", "-vv", str(parent / "clip.mp4")]
    steps = ((listing, before), (delete, code), (listing, after))
    calls = [(command, response(result)) for command, result in steps if result is not None]
    run = AsyncMock(side_effect=[result for _, result in calls])
    monkeypatch.setattr("unifi_protect_backup.purge.run_command", run)
    purge = Purge(db, relativedelta(days=1), "fixture:/", None, options)
    assert await purge._delete_file(str(parent / "clip.mp4")) is gone
    assert [shlex.split(call.args[0])[1:] for call in run.await_args_list] == [
        command + shlex.split(options) for command, _ in calls
    ]


@pytest.mark.parametrize("failure", [False, OSError("fixture delete failure")])
async def test_delete_failure_keeps_link_and_purge_continues(db, monkeypatch, failure):
    """Keep a failed link while processing another backup and the next event."""
    locks = BackupLocks()
    worker = _uploader(db, locks)
    await worker._update_database(_event("first"), TARGET)
    await db.execute("INSERT INTO backups VALUES (?, ?, ?)", ("first", "other", "sibling.mp4"))
    await worker._update_database(_event("second"), Path("fixture:/second.mp4"))
    monkeypatch.setattr(Purge, "_delete_file", AsyncMock(side_effect=[failure, True, True]))
    await _purge_once(db, monkeypatch, locks)
    assert await db.execute_fetchall("SELECT id, remote FROM backups") == [("first", "fixture")]
    assert await db.execute_fetchall("SELECT id FROM events") == [("first",)]


@pytest.mark.parametrize("same_remote", [True, False])
async def test_shared_path_and_last_reference_retry(db, monkeypatch, same_remote):
    """Keep a shared file until its last reference expires and deletes successfully."""
    locks = BackupLocks()
    worker = _uploader(db, locks)
    await worker._update_database(_event("expired"), TARGET)
    await worker._update_database(_event("surviving", NOW), TARGET if same_remote else Path("other:/shared.mp4"))
    delete = AsyncMock(return_value=True)
    monkeypatch.setattr(Purge, "_delete_file", delete)

    await _purge_once(db, monkeypatch, locks)
    assert await db.execute_fetchall("SELECT id FROM events") == [("surviving",)]
    assert delete.await_count == int(not same_remote)
    if same_remote:
        delete.side_effect = [False, True]
        await db.execute("UPDATE events SET end = ?", (OLD.timestamp(),))
        await db.commit()
        await _purge_once(db, monkeypatch, locks)
        assert await db.execute_fetchall("SELECT id FROM backups") == [("surviving",)]
        await _purge_once(db, monkeypatch, locks)
        assert await db.execute_fetchall("SELECT id FROM events") == []
