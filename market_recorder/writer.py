"""Rotating tape writer: one stream per (venue, trading_pair), always fresh unique files."""

from __future__ import annotations

import contextlib
import errno
import logging
import os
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
SESSION_ID_KEY = "session_id"
_UNSAFE = re.compile(r"[^A-Za-z0-9_.-]")
_SESSION_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")
_FD_DIR = Path("/proc/self/fd")


def _pinning_supported() -> bool:
    return (
        hasattr(os, "O_NOFOLLOW")
        and hasattr(os, "O_DIRECTORY")
        and {os.open, os.mkdir, os.stat} <= os.supports_dir_fd
        and _FD_DIR.is_dir()
    )


# Tape creation through pinned directory fds (Linux). The venue and pair directories are opened
# one component at a time from the root fd with O_DIRECTORY|O_NOFOLLOW (``mkdir(dir_fd=)`` for
# missing ones), so no path is re-walked after validation. dtp's TapeWriter only accepts a path,
# so the tape is created through ``/proc/self/fd/<pair dir fd>/<name>``: the kernel resolves that
# link to the pinned directory itself, and TapeWriter's exclusive create (O_CREAT|O_EXCL, which
# never follows a final symlink) refuses an existing name. Without /proc/self/fd, O_NOFOLLOW or
# dir_fd support (macOS, Windows) the path-based check below is used instead; it still rejects
# symlinked components but leaves a window between the check and the open.
PINNED_OPEN = _pinning_supported()


def _open_subdir(parent_fd: int, name: str, shown: Path) -> int:
    """Open (creating if missing) directory ``name`` under ``parent_fd`` without following links."""
    with contextlib.suppress(FileExistsError):
        os.mkdir(name, dir_fd=parent_fd)  # mkdir never follows a final symlink
    try:
        return os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            msg = f"refusing symlinked or non-directory output path {shown}"
            raise OSError(exc.errno, msg) from exc
        raise


def sanitize(name: str) -> str:
    """Make a venue/pair name safe as a single path component."""
    cleaned = _UNSAFE.sub("-", name).lstrip(".")
    return cleaned or "_"


def validate_session_id(value: str) -> str:
    """Return ``value`` if it is an exact ``str`` of 1-64 ASCII ``[A-Za-z0-9_-]`` characters."""
    if type(value) is not str or _SESSION_ID_RE.fullmatch(value) is None:
        msg = "session_id must be a plain str of 1-64 ASCII characters from [A-Za-z0-9_-]"
        raise ValueError(msg)
    return value


def _utc(ns: int) -> datetime:
    return datetime.fromtimestamp(ns / 1_000_000_000, tz=UTC)


class RotatingTapeWriter:
    """Writes records of one (venue, trading_pair) stream, rotating files.

    Files live at ``<out_dir>/<venue>/<PAIR>/<YYYYMMDD>T<HHMMSS>Z-<counter>.jsonl[.gz]`` (UTC).
    A new file is started on a UTC day change, after ``rotate_interval_s`` seconds (0 disables),
    or once the UNCOMPRESSED bytes written exceed ``max_bytes``. Every file is a brand new path
    (never reused), opened lazily on first write.

    With a ``session_id`` every file header carries it as ``extra["session_id"]``; without one
    (the default) the header's ``extra`` stays empty.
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
        session_id: str | None = None,
    ) -> None:
        self._session_id = None if session_id is None else validate_session_id(session_id)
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
        """Create the stream directory, refusing symlinked or junctioned components below the root.

        ``Path.is_junction`` (Python 3.12+) catches Windows junctions, which ``is_symlink`` misses
        and which may point at another directory inside the root.
        """
        current = self._root
        for part in self._dir.relative_to(self._root).parts:
            current /= part
            is_junction = getattr(current, "is_junction", None)
            if current.is_symlink() or (callable(is_junction) and is_junction()):
                msg = (
                    f"refusing symlinked or junctioned output path {current}"
                    f" (must stay under {self._root})"
                )
                raise OSError(msg)
            current.mkdir(exist_ok=True)
        if not self._dir.resolve().is_relative_to(self._root.resolve()):
            msg = f"output path {self._dir} resolves outside {self._root}"
            raise OSError(msg)

    def _pin_dir(self) -> int:
        """Open the stream directory as an fd, walking from the root without following links."""
        self._root.mkdir(parents=True, exist_ok=True)
        fd = os.open(self._root, os.O_RDONLY | os.O_DIRECTORY)
        shown = self._root
        try:
            for part in self._dir.relative_to(self._root).parts:
                shown /= part
                child = _open_subdir(fd, part, shown)
                os.close(fd)
                fd = child
        except BaseException:
            os.close(fd)
            raise
        return fd

    def _fresh_name(self, stamp: str, exists: Callable[[str], bool]) -> str:
        while True:
            name = f"{stamp}-{self._counter}{self._suffix}"
            self._counter += 1
            if not exists(name):
                return name

    def _fresh_path(self, stamp: str) -> Path:
        """Path-based fallback (no fd pinning): validate, then pick an unused name."""
        self._root.mkdir(parents=True, exist_ok=True)
        self._ensure_dir()
        name = self._fresh_name(
            stamp, lambda n: (self._dir / n).is_symlink() or (self._dir / n).exists()
        )
        return self._dir / name

    def _enter(self, target: Path, header: TapeHeader) -> TapeWriter:
        stack = ExitStack()
        try:
            writer = stack.enter_context(TapeWriter(target, header))
        except BaseException:
            stack.close()
            raise
        self._stack = stack
        return writer

    def _open_pinned(self, stamp: str, header: TapeHeader) -> tuple[Path, TapeWriter]:
        dir_fd = self._pin_dir()
        try:

            def exists(name: str) -> bool:
                try:
                    os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
                except FileNotFoundError:
                    return False
                return True

            name = self._fresh_name(stamp, exists)
            writer = self._enter(_FD_DIR / str(dir_fd) / name, header)
        finally:
            os.close(dir_fd)  # the open file keeps its own reference
        path = self._dir / name
        self._check_published(path, self._opened_identity(writer))
        return path, writer

    @staticmethod
    def _opened_identity(writer: TapeWriter) -> os.stat_result:
        """``fstat`` of the descriptor ``writer`` actually writes to.

        dtp's TapeWriter only takes a path and always creates the file itself (O_EXCL, so it
        cannot be handed a file we opened), so its open descriptor is read from the private
        ``_fh``; ``fileno()`` reaches the raw file through gzip too.
        """
        fh = getattr(writer, "_fh", None)
        fileno = getattr(fh, "fileno", None)
        if not callable(fileno):
            msg = "cannot identify the open tape: TapeWriter exposes no file descriptor"
            raise OSError(errno.EBADF, msg)
        return os.fstat(fileno())

    @staticmethod
    def _check_published(path: Path, created: os.stat_result) -> None:
        """Raise OSError unless ``path`` still names the open tape (``created`` is its fstat).

        A directory renamed after it was pinned leaves the tape where the directory went, and a
        replaced directory entry names another file, so the published pathname would be missing
        or wrong. The caller's write fails and closes the tape.
        """
        try:
            published = os.stat(path, follow_symlinks=False)
        except FileNotFoundError:
            published = None
        if published is None or (published.st_dev, published.st_ino) != (
            created.st_dev,
            created.st_ino,
        ):
            msg = f"output path {path} no longer names the tape created in the pinned directory"
            raise OSError(errno.ESTALE, msg)

    def _open(self) -> TapeWriter:
        now_ns = self._clock_ns()
        now = _utc(now_ns)
        stamp = now.strftime("%Y%m%dT%H%M%SZ")
        header = TapeHeader(
            created_ts_ns=now_ns,
            recorder=RECORDER_ID,
            venue=self._venue,
            trading_pair=self._pair,
            extra={SESSION_ID_KEY: self._session_id} if self._session_id is not None else {},
        )
        if PINNED_OPEN:
            path, writer = self._open_pinned(stamp, header)
        else:
            path = self._fresh_path(stamp)
            writer = self._enter(path, header)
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
