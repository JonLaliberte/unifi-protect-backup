"""Tests that the missing event checker can still recover a failed download.

The checker skips whatever `current_event` points at, so the downloader and the checker
are exercised together. Both downloader classes are covered; they share the same loop.
"""

import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
import pytz
from dateutil.relativedelta import relativedelta
from uiprotect.data.nvr import Event
from uiprotect.data.types import EventType

from unifi_protect_backup import downloader as standard, downloader_experimental as experimental
from unifi_protect_backup import missing_event_checker
from unifi_protect_backup.downloader import VideoDownloader
from unifi_protect_backup.downloader_experimental import VideoDownloaderExperimental
from unifi_protect_backup.missing_event_checker import MissingEventChecker
from unifi_protect_backup.unifi_protect_backup_core import create_database
from unifi_protect_backup.utils import VideoQueue, add_logging_level

# The checker logs at a custom level that `setup_logging` normally installs.
if not hasattr(logging, "EXTRA_DEBUG"):
    add_logging_level("EXTRA_DEBUG", logging.DEBUG - 1)

CAMERA = "67cb31f301131a03e401cf0e"
FAILED_ID = "e7c1b7d0-0d4a-4b31-9d1e-9f0f0a1b2c3d"


class _Camera:
    name = "Front Door"


class _NVR:
    timezone = pytz.utc


class _Bootstrap:
    def __init__(self):
        """Init."""
        self.nvr = _NVR()
        self.cameras = {CAMERA: _Camera()}


class _Protect:
    """Stub Protect API for both the downloader and the checker."""

    def __init__(self, events):
        """Init."""
        self.bootstrap = _Bootstrap()
        self.connect_event = asyncio.Event()
        self.connect_event.set()
        self._events = events
        self.calls = 0

    async def get_events(self, **kwargs):
        """Return the chunk once, then report exhaustion."""
        self.calls += 1
        return self._events if self.calls == 1 else []


class _SignallingQueue(asyncio.Queue):
    """Download queue that reports when the downloader asks for the next event.

    The downloader only asks again once the previous iteration has unwound, so the
    second `get()` marks the end of that iteration.
    """

    def __init__(self):
        """Init."""
        super().__init__()
        self.iteration_finished = asyncio.Event()
        self._gets = 0

    async def get(self):
        """Record the call, then hand over an event as usual."""
        self._gets += 1
        if self._gets == 2:
            self.iteration_finished.set()
        return await super().get()


def make_event(event_id: str, end: datetime | None = None) -> Event:
    """Build a completed motion event, old enough to skip the default wait unless an end is provided."""
    if end is None:
        end = datetime.now(timezone.utc) - timedelta(minutes=5)
    return Event.model_construct(
        id=event_id,
        type=EventType.MOTION,
        camera_id=CAMERA,
        start=end - timedelta(seconds=10),
        end=end,
        smart_detect_types=[],
    )


def make_downloader(downloader_class, db, protect, download_queue):
    """Build a real downloader whose downloads come back empty, failing `assert video is not None`."""
    downloader = downloader_class(
        protect=protect,
        db=db,
        download_queue=download_queue,
        upload_queue=VideoQueue(1024),
        color_logging=False,
        download_rate_limit=None,
        max_event_length=timedelta(minutes=5),
    )

    async def _no_video(event):
        return None

    downloader._download = _no_video
    return downloader


def make_checker(db, protect, downloader) -> MissingEventChecker:
    """Build a real checker watching the given downloader."""
    return MissingEventChecker(
        protect=protect,
        db=db,
        download_queue=downloader.download_queue,
        downloader=downloader,
        uploaders=[],
        retention=relativedelta(days=7),
        detection_types={"motion"},
        ignore_cameras=set(),
        cameras=set(),
    )


@pytest.fixture
async def event_db():
    """Build an in-memory database using the real production schema."""
    connection = await create_database(":memory:")
    yield connection
    await connection.close()


@pytest.fixture(params=[VideoDownloader, VideoDownloaderExperimental], ids=["standard", "experimental"])
async def failed_download(request, event_db):
    """Run one downloader iteration whose download fails, then yield it with a checker."""
    event = make_event(FAILED_ID)
    protect = _Protect([event])
    download_queue = _SignallingQueue()
    downloader = make_downloader(request.param, event_db, protect, download_queue)

    download_queue.put_nowait(event)
    task = asyncio.create_task(downloader.start())
    try:
        await asyncio.wait_for(download_queue.iteration_finished.wait(), timeout=5)
        yield downloader, make_checker(event_db, protect, downloader)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_failed_download_is_offered_again_by_the_checker(failed_download):
    """Nothing else retries it, so it has to come back."""
    _, checker = failed_download

    missing = [event.id async for event in checker._get_missing_events()]

    assert missing == [FAILED_ID]


async def test_failed_download_leaves_no_database_row(failed_download, event_db):
    """One failure is not enough to ignore the event, so the checker is its only route back."""
    async with event_db.execute("SELECT id FROM events") as cursor:
        assert await cursor.fetchall() == []


async def test_failed_download_clears_current_event(failed_download):
    """The attribute the checker reads to decide an event is in flight."""
    downloader, _ = failed_download

    assert downloader.current_event is None


NOW = datetime(2025, 11, 2, 6, 0, 5, tzinfo=timezone.utc)


class _FrozenDateTime(datetime):
    @classmethod
    def now(cls, tz=None):
        """Return the same instant to the missing event checker."""
        now = NOW.astimezone(tz)
        return now if tz is not None else now.replace(tzinfo=None)

    @classmethod
    def utcnow(cls):
        """Return the fixed test time as naive UTC."""
        return NOW.replace(tzinfo=None)


@pytest.fixture(params=[standard, experimental], ids=["standard", "experimental"])
def downloader_module(request, monkeypatch):
    """Select a downloader and freeze its wall clock."""
    monkeypatch.setattr(request.param, "datetime", _FrozenDateTime)
    return request.param


def make_waiting_downloader(module, protect, event_db, delay):
    """Create the selected downloader, optionally exercising the constructor default."""
    downloader_class = VideoDownloader if module is standard else VideoDownloaderExperimental
    return downloader_class(
        protect=protect,
        db=event_db,
        download_queue=asyncio.Queue(),
        upload_queue=VideoQueue(1024),
        color_logging=False,
        download_rate_limit=None,
        max_event_length=timedelta(minutes=5),
        **({} if delay is None else {"download_delay": delay}),
    )


@pytest.mark.parametrize(
    ("delay", "age", "expected_sleeps"),
    [
        (None, 2, [5.5]),
        (None, 7.4, [0.1]),
        (None, 7.4999, [0.0001]),
        (35.5, 10, [25.5]),  # End before the US Eastern fall-back transition
        (35, 9.123457, [25.876543]),
        (0, 0, []),
        (86400, 0, [86400.0]),
        (35, 60, []),
        (None, -9, [16.5]),
        (35, -3600, [3635.0]),
    ],
)
async def test_waits_only_for_remaining_delay(
    monkeypatch, caplog, downloader_module, event_db, delay, age, expected_sleeps
):
    """Anchor the delay to the reported event end, including future end times."""
    nvr_timezone = pytz.timezone("America/New_York")
    event = make_event(FAILED_ID, NOW - timedelta(seconds=age))
    protect = _Protect([])
    protect.bootstrap.nvr.timezone = nvr_timezone
    downloader = make_waiting_downloader(downloader_module, protect, event_db, delay)
    monkeypatch.setattr(downloader.base_logger, "propagate", True)
    caplog.set_level(logging.DEBUG, logger=downloader.base_logger.name)
    downloader.download_queue.put_nowait(event)
    sleeps = []
    downloads = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    async def record_download(event):
        downloads.append((event.end.timestamp(), sleeps.copy()))
        raise asyncio.CancelledError

    monkeypatch.setattr(downloader_module, "asyncio", SimpleNamespace(sleep=fake_sleep))
    monkeypatch.setattr(downloader, "_download", record_download)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(downloader.start(), timeout=5)
    assert downloads == [(NOW.timestamp() - age, expected_sleeps)]
    sleep_logs = [message for message in caplog.messages if message.startswith("  Sleeping")]
    assert sleep_logs == [
        f"  Sleeping ({seconds}s) to ensure clip is ready to download..." for seconds in expected_sleeps
    ]


async def test_checker_skips_waiting_and_queued_events(monkeypatch, downloader_module, event_db):
    """Keep waiting events visible to the checker and clear them on cancellation."""
    waiting = make_event(FAILED_ID, NOW)
    queued = make_event("e7c1b7d0-0d4a-4b31-9d1e-9f0f0a1b2c3e", NOW)
    unqueued = make_event("e7c1b7d0-0d4a-4b31-9d1e-9f0f0a1b2c3f", NOW)
    protect = _Protect([waiting.model_copy(), queued.model_copy(), unqueued])
    downloader = make_waiting_downloader(downloader_module, protect, event_db, 35)
    checker = make_checker(event_db, protect, downloader)
    monkeypatch.setattr(missing_event_checker, "datetime", _FrozenDateTime)
    downloader.download_queue.put_nowait(waiting)
    downloader.download_queue.put_nowait(queued)
    observations = []

    async def check_during_sleep(seconds):
        missing = [event.id async for event in checker._get_missing_events()]
        observations.append((seconds, downloader.current_event, missing))
        raise asyncio.CancelledError

    monkeypatch.setattr(downloader_module, "asyncio", SimpleNamespace(sleep=check_during_sleep))
    monkeypatch.setattr(downloader, "_download", check_during_sleep)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(downloader.start(), timeout=5)
    assert observations == [(35, waiting, [unqueued.id])]
    assert downloader.current_event is None
    assert downloader.download_queue.get_nowait() is queued


@pytest.fixture(params=[False, True], ids=["aware-utc", "naive-utc"])
def naive_utc(request, monkeypatch):
    """Exercise naive timestamps with the host clock set outside UTC."""
    if not request.param:
        yield False
        return
    if not hasattr(time, "tzset"):
        pytest.skip("Changing the host timezone requires time.tzset")
    try:
        with monkeypatch.context() as host_env:
            host_env.setenv("TZ", "EST5")
            time.tzset()
            yield True
    finally:
        time.tzset()


async def test_repeated_event_keeps_nvr_local_timestamps(monkeypatch, downloader_module, event_db, naive_utc):
    """Requeue the same object and preserve both the export instant and filename time."""
    nvr_timezone = pytz.timezone("Australia/Brisbane")
    end = NOW - timedelta(seconds=8)
    event = make_event(FAILED_ID, end.replace(tzinfo=None) if naive_utc else end)
    protect = _Protect([])
    protect.bootstrap.nvr.timezone = nvr_timezone
    downloader = make_waiting_downloader(downloader_module, protect, event_db, None)
    downloader._has_ffprobe = False
    for _ in range(2):
        downloader.download_queue.put_nowait(event)
    sleeps = []
    timestamps = []

    async def record_sleep(seconds):
        sleeps.append(seconds)

    async def record_download(event):
        timestamps.append((event.start.isoformat(), event.end.isoformat()))
        if len(timestamps) == 2:
            raise asyncio.CancelledError
        return b"clip"

    monkeypatch.setattr(downloader_module, "asyncio", SimpleNamespace(sleep=record_sleep))
    monkeypatch.setattr(downloader, "_download", record_download)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(downloader.start(), timeout=5)

    expected = tuple(t.astimezone(nvr_timezone).isoformat() for t in (end - timedelta(seconds=10), end))
    assert timestamps == [expected, expected]
    assert sleeps == []
