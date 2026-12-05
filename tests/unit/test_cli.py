import sys
import textwrap
from pathlib import Path

import pytest
from data_type_primitives.tape import QuoteRecord, TapeReader

from market_recorder.cli import FactoryError, main, resolve_factory

FACTORY_SRC = textwrap.dedent(
    """
    import asyncio
    import os
    import signal
    from contextlib import asynccontextmanager
    from decimal import Decimal
    from types import SimpleNamespace


    class Gateway:
        def __init__(self):
            self.cbs = {}

        @asynccontextmanager
        async def _cm(self):
            yield

        async def subscribe_orderbook(self, pair, callback):
            self.cbs[pair] = callback
            return self._cm()

        async def subscribe_trades(self, pair, callback):
            asyncio.get_running_loop().call_later(0.05, self._fire, pair)
            return self._cm()

        def _fire(self, pair):
            self.cbs[pair](
                SimpleNamespace(
                    trading_pair=pair,
                    bids=[(Decimal("99"), Decimal("1"))],
                    asks=[(Decimal("101"), Decimal("2"))],
                    update_id=1,
                    recv_ts_ns=None,
                    exch_ts_ns=None,
                    venue_seq=None,
                    is_snapshot=True,
                    gap_before=False,
                )
            )
            os.kill(os.getpid(), signal.SIGTERM)


    def make():
        return Gateway()


    async def make_async():
        return Gateway()


    class SilentGateway(Gateway):
        async def subscribe_trades(self, pair, callback):
            return self._cm()


    def make_silent():
        return SilentGateway()


    def make_broken():
        raise RuntimeError("no creds")


    not_callable = 3
    """
)


@pytest.fixture
def factory_module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    name = "fake_gateway_factory_mod"
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / f"{name}.py").write_text(FACTORY_SRC)
    monkeypatch.syspath_prepend(str(src_dir))
    yield name
    sys.modules.pop(name, None)


@pytest.mark.skipif(sys.platform == "win32", reason="the fake gateway sends itself SIGTERM")
@pytest.mark.parametrize("attr", ["make", "make_async"])
@pytest.mark.parametrize("gzip_flag", ["--gzip", "--no-gzip"])
def test_record_happy_path(tmp_path: Path, factory_module: str, attr: str, gzip_flag: str) -> None:
    out = tmp_path / "tapes"
    rc = main(
        [
            "record",
            "--gateway-factory",
            f"{factory_module}:{attr}",
            "--pairs",
            "BTC-USD",
            "--out-dir",
            str(out),
            "--log-level",
            "warning",
            gzip_flag,
        ]
    )
    assert rc == 0
    (path,) = list((out / "kraken" / "BTC-USD").iterdir())
    assert path.name.endswith(".jsonl.gz" if gzip_flag == "--gzip" else ".jsonl")
    (rec,) = list(TapeReader(path))
    assert isinstance(rec, QuoteRecord)
    assert rec.venue == "kraken"


@pytest.mark.parametrize(
    ("spec", "message"),
    [
        ("nocolon", "expected MODULE:CALLABLE"),
        (":make", "expected MODULE:CALLABLE"),
        ("no_such_module_xyz:make", "cannot import factory module"),
        ("{mod}:missing", "has no callable 'missing'"),
        ("{mod}:not_callable", "has no callable 'not_callable'"),
        ("{mod}:make_broken", "gateway factory failed: no creds"),
    ],
)
def test_record_bad_factory_returns_2(
    tmp_path: Path,
    factory_module: str,
    capsys: pytest.CaptureFixture[str],
    spec: str,
    message: str,
) -> None:
    rc = main(
        ["record", "--gateway-factory", spec.format(mod=factory_module), "--out-dir", str(tmp_path)]
    )
    assert rc == 2
    assert message in capsys.readouterr().err


def test_record_stall_exits_1(
    tmp_path: Path, factory_module: str, capsys: pytest.CaptureFixture[str]
) -> None:
    rc = main(
        [
            "record",
            "--gateway-factory",
            f"{factory_module}:make_silent",
            "--out-dir",
            str(tmp_path),
            "--stall-timeout",
            "0.1",
            "--rotate-interval",
            "0",
        ]
    )
    assert rc == 1
    assert "stall" in capsys.readouterr().err


def test_resolve_factory_returns_callable(factory_module: str) -> None:
    assert callable(resolve_factory(f"{factory_module}:make"))
    with pytest.raises(FactoryError):
        resolve_factory("bogus")


def test_record_requires_gateway_factory(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["record"])
    assert exc.value.code == 2
    assert "--gateway-factory" in capsys.readouterr().err
