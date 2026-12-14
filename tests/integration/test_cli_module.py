"""Integration smoke test: the CLI runs as a real process."""

import subprocess  # noqa: S404
import sys

import pytest

import market_recorder


@pytest.mark.integration
def test_module_version_subprocess() -> None:
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-m", "market_recorder.cli", "--version"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0
    assert market_recorder.__version__ in result.stdout
