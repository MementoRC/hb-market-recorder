# hb-market-recorder

Records L1 market data (best bid/ask) and trades to JSONL(.gz) tapes, for later replay and analysis.

**Planning:** [MementoRC/hummingbot#87 "Plan: Market data recording & replay"](https://github.com/MementoRC/hummingbot/issues/87)

## Status

Scaffold only. The CLI is a stub (`record` prints "not implemented yet" and exits 2). The first
deliverable (Kraken BTC/USD + ETH/USD L1 + trades to a JSONL(.gz) tape) belongs to the dedicated
per-package session.

## Layer and dependencies

L2 domain package under ADR 0001:

- Depends only on L0/L1 packages.
- Consumes an injected `MarketDataGateway`-shaped `Protocol`, composed at L3.
- Never imports `hb-market-connector` (no L2 -> L2) and never imports `hummingbot`. An
  import-linter `forbidden` contract (`pixi run lint-boundaries`) enforces both.
- No runtime dependencies yet. `hb-data-type-primitives>=0.14.0` (tape record types + JSONL codec,
  pending dtp#81) is added by the implementing session.
- Python and conda-forge only.

## Development

```bash
pixi install
pixi run check      # conda-first, lint, format-check, typecheck, import boundaries, bandit, tests
pixi run hb-market-recorder --version
```

## Running as a systemd user service

**Not runnable yet:** `record` is a stub that exits 2, so with the unit's `Restart=on-failure` the
service would restart every 10 seconds without recording anything. Do not enable the unit until
`record` has a long-running implementation. The setup below is the intended deployment.

The recorder runs as its own service, never under the hummingbot rebuild cron. A user unit template
is in `deploy/systemd/hb-market-recorder.service`:

```bash
mkdir -p ~/.config/systemd/user
sed 's|@INSTALL_DIR@|/path/to/hb-market-recorder|' deploy/systemd/hb-market-recorder.service \
  > ~/.config/systemd/user/hb-market-recorder.service
systemctl --user daemon-reload
systemctl --user enable --now hb-market-recorder
```

## Branch flow

Work lands on `development` through PRs. `development` is promoted to `main` by a promote PR; release
tags are created on promotion to `main` (release-please).

## License

Apache-2.0
