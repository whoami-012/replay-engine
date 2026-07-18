# StockPilot Replay Engine

Production-oriented, in-process historical candle replay for StockPilot. It discovers CSVs,
validates their quality, writes deterministic Parquet datasets, and exposes one replay core
through Python, REST, WebSocket, and CLI adapters.

## Setup

Requires Python 3.12+.

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -e ".[dev]"
.venv\Scripts\stockpilot-replay datasets scan data/raw
.venv\Scripts\stockpilot-replay datasets normalize
.venv\Scripts\uvicorn replay_engine.app.main:app --host 127.0.0.1 --port 8000
```

The service never reads `.env` files. Set `STOCKPILOT_REPLAY_*` environment variables or pass
[replay-engine.example.toml](replay-engine.example.toml) to `load_settings`. See
[.env.example](.env.example) for non-secret environment examples.

## Data lifecycle

```text
data/raw/*.csv -> discovery -> validation -> data/normalized/<id>.parquet
                                     |       data/manifests/<id>.json
                                     +-----> data/quarantine/<hash>.json (report only)
```

Raw files are not modified, moved, or copied. Quarantine contains a validation report and leaves
the original source untouched. Dataset IDs derive from canonical metadata plus the raw SHA-256
content hash, so repeated normalization is idempotent.

See [dataset format](docs/dataset-format.md), [architecture](docs/architecture.md), and
[replay API](docs/replay-api.md).

## Python provider

```python
provider = ReplayMarketDataProvider(manager)
subscription = MarketSubscription(dataset_ids=[dataset_id], mode="maximum")

async for event in provider.stream(subscription):
    await consumer.handle(event)
```

The provider emits immutable `MarketEvent` values with timezone-aware timestamps and `Decimal`
prices. An Upstox adapter can implement the same `MarketDataProvider` protocol.

## Quality and verification

```powershell
.venv\Scripts\python -m pytest tests/test_validation.py tests/test_replay.py tests/test_api.py
.venv\Scripts\ruff check replay_engine tests
.venv\Scripts\mypy replay_engine
```

## Known limitations

- Normalization currently loads one CSV into memory; large archives should be extracted selectively
  and normalized one file at a time. Chunked external sorting is a future optimization.
- Trading-session completeness uses the default NSE 09:15–15:30 session window. Exchange calendars
  and holidays are not yet configurable.
- Session state is intentionally process-local. CLI `replay inspect` is useful only when invoked in
  an embedded/shared process; use REST to inspect a running server session.
- WebSocket subscribers receive only events produced after subscription. There is no replay buffer.
- CSV files inside ZIP archives are not scanned directly; extract only needed files under `data/raw`.
