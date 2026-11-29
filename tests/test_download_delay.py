"""Tests for configuring the clip download delay."""

import asyncio
from datetime import timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from click.testing import CliRunner

from unifi_protect_backup import cli, unifi_protect_backup_core as core


@pytest.fixture
def invoke_cli():
    """Invoke the CLI with test credentials and only explicitly supplied option values."""

    def invoke(args, env=None):
        option_env = {}
        for param in cli.main.params:
            names = param.envvar
            option_env.update(dict.fromkeys([names] if isinstance(names, str) else names or ()))
        option_env.update(env or {})
        return CliRunner().invoke(
            cli.main,
            [
                "--address",
                "protect.invalid",
                "--username",
                "test",
                "--password",
                "test",
                "--rclone-destination",
                "test:backups",
                *args,
            ],
            env=option_env,
        )

    return invoke


@pytest.mark.parametrize(
    ("args", "env_value", "downloader_class", "expected"),
    [
        ([], None, core.VideoDownloader, 7.5),
        ([], "", core.VideoDownloader, 7.5),
        ([], "86400", core.VideoDownloader, 86400),
        (["--download-delay", "0"], "35.5", core.VideoDownloader, 0),
        (["--experimental-downloader"], "35.5", core.VideoDownloaderExperimental, 35.5),
    ],
)
def test_passes_configured_delay_to_downloader(
    monkeypatch, tmp_path, invoke_cli, args, env_value, downloader_class, expected
):
    """Pass the CLI or environment value through the core to the selected downloader."""
    protect = SimpleNamespace(
        update=AsyncMock(),
        bootstrap=SimpleNamespace(nvr=SimpleNamespace(timezone=timezone.utc), cameras={}),
    )
    monkeypatch.setattr(core, "ProtectApiClient", Mock(return_value=protect))
    monkeypatch.setattr(core.UnifiProtectBackup, "_check_rclone", AsyncMock())
    monkeypatch.setattr(core, "create_database", AsyncMock(return_value=AsyncMock()))
    monkeypatch.setattr(core, "setup_logging", Mock())
    monkeypatch.setattr(cli, "run", lambda coro, **kwargs: asyncio.run(coro))

    for name in ("VideoUploader", "EventListener", "Purge", "MissingEventChecker"):
        monkeypatch.setattr(core, name, Mock(return_value=SimpleNamespace(start=AsyncMock())))

    started = []

    async def record_delay(self):
        started.append((type(self), self._download_delay))

    monkeypatch.setattr(core.VideoDownloader, "start", record_delay)
    monkeypatch.setattr(core.VideoDownloaderExperimental, "start", record_delay)
    monkeypatch.setenv("EXPERIMENTAL_DOWNLOADER", "1")
    env = {"DOWNLOAD_DELAY": env_value, "SQLITE_PATH": str(tmp_path / "events.sqlite")}
    result = invoke_cli(args, env=env)

    assert result.exit_code == 0, result.output
    assert started == [(downloader_class, expected)]


@pytest.mark.parametrize("value", ["-1", "nan", "inf", "86400.000001", "1e308"])
@pytest.mark.parametrize("via_env", [False, True])
def test_rejects_invalid_delay(monkeypatch, invoke_cli, value, via_env):
    """Reject invalid delays from either source before starting the app."""
    backup = Mock(side_effect=AssertionError("invalid delay reached backup setup"))
    monkeypatch.setattr(cli, "UnifiProtectBackup", backup)
    args = [] if via_env else [f"--download-delay={value}"]
    result = invoke_cli(args, env={"DOWNLOAD_DELAY": value} if via_env else None)

    assert result.exit_code == 2
    assert "Invalid value for '--download-delay'" in result.output
    backup.assert_not_called()
