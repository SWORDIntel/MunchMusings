# Source Verification Sprint

_Generated: 2026-07-06T07:07:15Z._

## Purpose
- Keep source verification rerunnable and keyed by `source_id`.
- Preserve analyst-entered state while refreshing derived source metadata from `recent_accounting.csv`.
- Track only date-bearing source rows here; connector, query, and staged external execution infrastructure lives in `plans/connector_readiness.csv` and is actioned through `EXT-*` queue rows.
- Sync verification lanes without duplicating milestone tasks.

## Snapshot
- verified: 10

## Lanes
- baseline_refresh: 5
- humanitarian_feed: 1
- macro_price: 1
- market_monitor: 3

## Rerun
- `python bootstrap.py --verification-sprint` refreshes the ledger-backed tracker plus derived `VER-*` and `EXT-*` queue rows.
- It also refreshes the staged request-contract artifacts for manifest rows still marked `staged_external`.
