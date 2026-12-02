"""Smoke tests for the bootstrap scaffold."""

import pytest

import market_recorder
from market_recorder.cli import main


def test_import_exposes_version() -> None:
    assert isinstance(market_recorder.__version__, str)
    assert market_recorder.__version__


def test_cli_version(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["--version"])
    assert exc.value.code == 0
    assert market_recorder.__version__ in capsys.readouterr().out


def test_cli_no_command_prints_help(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 0
    assert "usage:" in capsys.readouterr().out


def test_cli_record_without_factory_is_a_usage_error(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["record"])
    assert exc.value.code == 2
    assert "--gateway-factory" in capsys.readouterr().err
