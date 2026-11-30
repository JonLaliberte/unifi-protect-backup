# noqa: D100

import asyncio
import json
import logging
import os
import time
from datetime import datetime
from os.path import split

import aiosqlite
from dateutil.relativedelta import relativedelta

from unifi_protect_backup.utils import BackupLocks, run_command, wait_until

logger = logging.getLogger(__name__)


async def tidy_empty_dirs(base_dir_path):
    """Delete any empty directories in `base_dir_path` via rclone."""
    returncode, stdout, stderr = await run_command(f'rclone rmdirs -vv --ignore-errors --leave-root "{base_dir_path}"')
    if returncode != 0:
        logger.error(" Failed to tidy empty dirs")


class Purge:
    """Deletes old files from rclone remotes."""

    def __init__(
        self,
        db: aiosqlite.Connection,
        retention: relativedelta,
        rclone_destination: str,
        interval: relativedelta | None,
        rclone_purge_args: str = "",
        locks: BackupLocks | None = None,
    ):
        """Init.

        Args:
            db (aiosqlite.Connection): Async SQlite database connection to purge clips from
            retention (relativedelta): How long clips should be kept
            rclone_destination (str): What rclone destination the clips are stored in
            interval (relativedelta): How often to purge old clips
            rclone_purge_args (str): Optional extra arguments to pass to `rclone delete` directly.
            locks (BackupLocks): Coordination shared with the uploaders.

        """
        self._db: aiosqlite.Connection = db
        self.retention: relativedelta = retention
        self.rclone_destination: str = rclone_destination
        self.interval: relativedelta = interval if interval is not None else relativedelta(days=1)
        self.rclone_purge_args: str = rclone_purge_args
        self._locks = locks if locks is not None else BackupLocks()

    async def _delete_file(self, target: str) -> bool:
        # The uploader uses double quotes, so the shell may have changed these paths.
        if any(char in target for char in ('"%!' if os.name == "nt" else '"$`\\')):
            return False
        remote, _, path = target.partition(":")
        parent, name = split(path)

        async def command(operation, path):
            if os.name == "nt" and path.endswith("\\"):
                path += "\\"
            return await run_command(f'rclone {operation} "{path}" {self.rclone_purge_args}')

        async def listing():
            status, output, _ = await command("lsjson --no-modtime --no-mimetype", f"{remote}:{parent}")
            entries = json.loads(output) if status == 0 else []
            names = dict.fromkeys((entry["Name"] for entry in entries), False)
            names.update((entry["Name"], True) for entry in entries if entry["IsDir"])
            # rclone can list the requested parent as a file instead of listing its contents.
            if len(names) == 1 and names.get(split(parent)[1]) is False:
                return 1, {}
            return status, names

        _, before = await listing()
        if before.get(name):
            return False
        if name not in before:
            # Purge args can hide a file from a successful listing.
            return remote == self.rclone_destination.partition(":")[0] and bool(before) and not self.rclone_purge_args

        code, _, _ = await command("delete -vv", target)
        if code:
            return False
        status, after = await listing()
        return (status == 0 and name not in after) or status == 3

    async def start(self):
        """Run main loop."""
        while True:
            try:
                deleted_a_file = False

                # For every event older than the retention time
                retention_oldest_time = time.mktime((datetime.now() - self.retention).timetuple())
                destinations = self._locks.destinations
                uploading = set(destinations)
                async with self._locks.write:
                    expired = await self._db.execute_fetchall(
                        "SELECT id FROM events WHERE end < ?", (retention_oldest_time,)
                    )
                for (event_id,) in expired:
                    logger.info(f"Purging event: {event_id}.")
                    backups = await self._db.execute_fetchall(
                        "SELECT remote, path FROM backups WHERE id = ?", (event_id,)
                    )
                    for remote, path in backups:
                        target = f"{remote}:{path}"
                        if target in uploading or target in destinations:
                            continue
                        finished = destinations[target] = asyncio.Event()
                        try:
                            shared = bool(
                                await self._db.execute_fetchall(
                                    "SELECT 1 FROM backups WHERE remote = ? AND path = ? AND id IS NOT ? LIMIT 1",
                                    (remote, path, event_id),
                                )
                            )
                            try:
                                confirmed = shared or await self._delete_file(target)
                            except Exception:
                                logger.warning("Could not verify deletion of %s", target, exc_info=True)
                                continue
                            if not confirmed:
                                logger.warning("Keeping backup record for %s", target)
                                continue
                            async with self._locks.write:
                                await self._db.execute(
                                    "DELETE FROM backups WHERE id = ? AND remote = ?", (event_id, remote)
                                )
                                await self._db.commit()
                            deleted_a_file |= not shared
                        finally:
                            del destinations[target]
                            finished.set()
                    async with self._locks.write:
                        await self._db.execute(
                            "DELETE FROM events WHERE id = ? AND NOT EXISTS(SELECT 1 FROM backups WHERE id = ?)",
                            (event_id, event_id),
                        )
                        await self._db.commit()

                if deleted_a_file:
                    await tidy_empty_dirs(self.rclone_destination)

            except Exception as e:
                logger.error("Unexpected exception occurred during purge:", exc_info=e)

            next_purge_time = datetime.now() + self.interval
            logger.extra_debug(f"sleeping until {next_purge_time}")
            await wait_until(next_purge_time)
