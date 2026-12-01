"""Command line entrypoint for hb-market-recorder."""

from __future__ import annotations

import argparse
import sys
from typing import TYPE_CHECKING

from market_recorder.__about__ import __version__

if TYPE_CHECKING:
    from collections.abc import Sequence


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="hb-market-recorder",
        description="Record L1 market data and trades to JSONL(.gz) tapes.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command")
    sub.add_parser("record", help="record market data to a tape (not implemented yet)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI and return the process exit code."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command == "record":
        print("not implemented yet", file=sys.stderr)
        return 2
    parser.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
