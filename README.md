# hb-market-recorder

Records L1 market data (best bid/ask) and trades to JSONL(.gz) tapes, for later replay and analysis.

**Planning:** [MementoRC/hummingbot#87 "Plan: Market data recording & replay"](https://github.com/MementoRC/hummingbot/issues/87)

## Status

`record` captures top-of-book (L1) quotes and trades (default Kraken `BTC-USD,ETH-USD`) from an
injected market-data gateway and writes them as hb-tape JSONL(.gz) files:
`<out>/<venue>/<PAIR>/<YYYYMMDD>T<HHMMSS>Z-<n>.jsonl[.gz]` (UTC), rotated on UTC day change and
optionally past `--max-bytes` uncompressed bytes, and every `--rotate-interval` seconds (default
3600; 0 disables). SIGTERM/SIGINT stop it cleanly (subscriptions are released and files closed).
There is no flush API: data loss on SIGKILL or a crash is bounded by the rotate interval (the open
file's unflushed tail).

On a venue gap without a snapshot, quotes pause until the next snapshot (no partial-book quotes).

The recorder exits 1 (so `Restart=on-failure` fires) after 5 consecutive tape write failures, or
when no update or trade arrives for `--stall-timeout` seconds (default 300; 0 disables).

```bash
hb-market-recorder record --gateway-factory my_pkg.gateway:make_gateway \
  --pairs BTC-USD,ETH-USD --out-dir ./tapes [--no-gzip] [--max-bytes N] [--log-level INFO]
```

`MODULE:CALLABLE` returns the gateway (sync or awaitable); it is supplied by the L3 composition.
A bad factory exits 2 with a clear message.

## Layer and dependencies

L2 domain package under ADR 0001:

- Depends only on L0/L1 packages.
- Consumes an injected `MarketDataGateway`-shaped `Protocol`, composed at L3.
- Never imports `hb-market-connector` (no L2 -> L2) and never imports `hummingbot`. An
  import-linter `forbidden` contract (`pixi run lint-boundaries`) enforces both.
- Runtime dependency: `hb-data-type-primitives>=0.13.3,<0.14` (tape record types + JSONL codec),
  pinned to the `v0.13.3` tag.
- Run one recorder instance per --out-dir (writers are not shared across processes).
- Python and conda-forge only.

## Tape header

Every tape written by a `Recorder` carries `extra["session_id"]` in its header. The id lives per
`Recorder` instance and is stable across file rotation within it. The CLI creates one `Recorder`
per process run, so the generated default (a random UUID4 hex) is new on every start and distinct
for concurrent recorders. A caller that injects `session_id` (a library use; the CLI never does)
is responsible for its uniqueness; the injected format is ASCII `[A-Za-z0-9_-]`, 1-64 chars. A
bare `RotatingTapeWriter` writes the id only when one is given, and validates it the same way.
Replay should
treat a change of `session_id` for a (venue, pair) as a recorder restart (reset the book; `seq`
restarts), and treat a missing key (tapes from 0.1.1 and earlier) as unknown.

## Development

```bash
pixi install
pixi run check      # conda-first, lint, format-check, typecheck, import boundaries, bandit, tests
pixi run hb-market-recorder --version
```

## Running as a systemd user service

The recorder runs as its own user service, never under the hummingbot rebuild cron. A unit template
is in `deploy/systemd/hb-market-recorder.service` (`Restart=on-failure`, `KillSignal=SIGTERM`,
`TimeoutStopSec=30`). Fill the placeholders: `@PIXI@` (ABSOLUTE path to the pixi binary),
`@INSTALL_DIR@`, `@GATEWAY_FACTORY@` (the `MODULE:CALLABLE`) and `@TAPE_DIR@`:

```bash
mkdir -p ~/.config/systemd/user
sed -e 's|@PIXI@|'"$(command -v pixi)"'|' \
    -e 's|@INSTALL_DIR@|/path/to/hb-market-recorder|' \
    -e 's|@GATEWAY_FACTORY@|my_pkg.gateway:make_gateway|' \
    -e 's|@TAPE_DIR@|/path/to/tapes|' \
    deploy/systemd/hb-market-recorder.service \
  > ~/.config/systemd/user/hb-market-recorder.service
systemctl --user daemon-reload
systemctl --user enable --now hb-market-recorder
```

## Branch flow

Work lands on `development` through PRs. `development` is promoted to `main` by a promote PR; release
tags are created on promotion to `main` (release-please).

## License

Apache-2.0
