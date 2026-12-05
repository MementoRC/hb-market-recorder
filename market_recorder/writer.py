"""Rotating tape writer: one stream per (venue, trading_pair), always fresh unique files."""

from __future__ import annotations

import logging
import re
import time
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from data_type_primitives.tape import TapeHeader, TapeWriter, encode_record

from market_recorder.__about__ import __version__

if TYPE_CHECKING:
    from collections.abc import Callable

    from data_type_primitives.tape import TapeRecord

logger = logging.getLogger(__name__)

RECORDER_ID = f"hb-market-recorder {__version__}"
_UNSAFE = re.compile(r"[^A-Za-z0-9_.-]")


def sanitize(name: str) -> str:
    """Make a venue/pair name safe as a single path component."""
    cleaned = _UNSAFE.sub("-", name).lstrip(".")
    return cleaned or "_"


def _utc(ns: int) -> datetime:
    return datetime.fromtimestamp(ns / 1_000_000_000, tz=UTC)


class RotatingTapeWriter:
    """Writes records of one (venue, trading_pair) stream, rotating files.

    Files live at ``<out_dir>/<venue>/<PAIR>/<YYYYMMDD>T<HHMMSS>Z-<counter>.jsonl[.gz]`` (UTC).
    A new file is started on a UTC day change, after ``rotate_interval_s`` seconds (0 disables),
    or once the UNCOMPRESSED bytes written exceed ``max_bytes``. Every file is a brand new path
    (never reused), opened lazily on first write.
    """

    def __init__(
        self,
        out_dir: Path,
        venue: str,
        trading_pair: str,
        *,
        gzip_enabled: bool = True,
        max_bytes: int | None = None,
        rotate_interval_s: float = 0,
        clock_ns: Callable[[], int],
        monotonic_ns: Callable[[], int] = time.monotonic_ns,
    ) -> None:
        self._rotate_ns = int(rotate_interval_s * 1_000_000_000)
        self._mono_ns = monotonic_ns
        self._opened_mono_ns = 0
        self.closed = False
        self.close_failures = 0  # file closes that raised; buffered records may have been lost
        self._root = Path(out_dir)
        self._dir = self._root / sanitize(venue) / sanitize(trading_pair)
        self._venue = venue
        self._pair = trading_pair
        self._suffix = ".jsonl.gz" if gzip_enabled else ".jsonl"
        self._max_bytes = max_bytes
        self._clock_ns = clock_ns
        self._counter = 0
        self._stack: ExitStack | None = None
        self._writer: TapeWriter | None = None
        self._day: str | None = None
        self._bytes = 0
        self.paths: list[Path] = []

    def _ensure_dir(self) -> None:
        """Create the stream directory, refusing symlinked components below the output root."""
        current = self._root
        for part in self._dir.relative_to(self._root).parts:
            current /= part
            if current.is_symlink():
                msg = f"refusing symlinked output path {current} (must stay under {self._root})"
                raise OSError(msg)
            current.mkdir(exist_ok=True)
        if not self._dir.resolve().is_relative_to(self._root.resolve()):
            msg = f"output path {self._dir} resolves outside {self._root}"
            raise OSError(msg)

    def _fresh_path(self, now: datetime) -> Path:
        self._root.mkdir(parents=True, exist_ok=True)
        self._ensure_dir()
        stamp = now.strftime("%Y%m%dT%H%M%SZ")
        while True:
            path = self._dir / f"{stamp}-{self._counter}{self._suffix}"
            self._counter += 1
            if not (path.is_symlink() or path.exists()):
                return path

    def _open(self) -> TapeWriter:
        now_ns = self._clock_ns()
        now = _utc(now_ns)
        path = self._fresh_path(now)
        header = TapeHeader(
            created_ts_ns=now_ns,
            recorder=RECORDER_ID,
            venue=self._venue,
            trading_pair=self._pair,
        )
        stack = ExitStack()
        try:
            writer = stack.enter_context(TapeWriter(path, header))
        except BaseException:
            stack.close()
            raise
        self._stack = stack
        self._writer = writer
        self._day = now.strftime("%Y%m%d")
        self._opened_mono_ns = self._mono_ns()
        self._bytes = len(encode_record(header)) + 1
        self.paths.append(path)
        return writer

    def _needs_rotation(self) -> bool:
        if self._writer is None:
            return False
        now_ns = self._clock_ns()
        if self._day != _utc(now_ns).strftime("%Y%m%d"):
            return True
        # interval measured on the monotonic clock: a wall-clock rollback must not stall rotation
        if self._rotate_ns > 0 and self._mono_ns() - self._opened_mono_ns >= self._rotate_ns:
            return True
        return self._max_bytes is not None and self._bytes > self._max_bytes

    def write(self, record: TapeRecord) -> bool:
        """Append a record, rotating first when due.

        Returns False (record dropped, nothing reopened) after the final ``close()``. On a write
        error the current file is closed (close errors are logged) and the error re-raised, so the
        next write starts a fresh file.
        """
        if self.closed:
            logger.debug("dropping record for closed writer %s %s", self._venue, self._pair)
            return False
        try:
            if self._needs_rotation():
                self._close_current()
            writer = self._writer or self._open()
            writer.write(record)
            self._bytes += len(encode_record(record)) + 1
        except BaseException:
            try:
                self._close_current()
            except Exception:
                logger.exception("closing failed tape %s %s", self._venue, self._pair)
            raise
        return True

    def _close_current(self) -> None:
        stack, self._stack = self._stack, None
        self._writer = None
        if stack is not None:
            try:
                stack.close()
            except BaseException:
                # buffered records with committed seq may be lost: never cleared, see Recorder
                self.close_failures += 1
                logger.error("closing tape for %s %s failed", self._venue, self._pair)
                raise

    def close(self) -> None:
        """Final close (idempotent): closes the current file; later writes are dropped."""
        self.closed = True
        self._close_current()
