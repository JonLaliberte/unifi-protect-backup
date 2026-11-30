# noqa: D100

import asyncio
import logging
import time
from datetime import datetime

import aiosqlite
from dateutil.relativedelta import relativedelta

from unifi_protect_backup.utils import BackupLocks, run_command, wait_until

logger = logging.getLogger(__name__)


async def delete_file(file_path, rclone_purge_args):
    """Delete `file_path` via rclone."""
    returncode, stdout, stderr = await run_command(f'rclone delete -vv "{file_path}" {rclone_purge_args}')
    if returncode != 0:
        logger.error(f" Failed to delete file: '{file_path}'")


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
                            break
                        finished = destinations[target] = asyncio.Event()
                        try:
                            await delete_file(target, self.rclone_purge_args)
                            logger.debug(f" Deleted: {target}")
                            deleted_a_file = True
                        finally:
                            del destinations[target]
                            finished.set()
                    else:
                        async with self._locks.write:
                            await self._db.execute("DELETE FROM events WHERE id = ?", (event_id,))
                            await self._db.commit()

                if deleted_a_file:
                    await tidy_empty_dirs(self.rclone_destination)

            except Exception as e:
                logger.error("Unexpected exception occurred during purge:", exc_info=e)

            next_purge_time = datetime.now() + self.interval
            logger.extra_debug(f"sleeping until {next_purge_time}")
            await wait_until(next_purge_time)
