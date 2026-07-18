# Dataset format

## Supported CSV variants

Column names are matched case-insensitively after punctuation normalization. Supported aliases include:

| Canonical | Common aliases |
|---|---|
| timestamp | `timestamp`, `datetime`, `date`, `time`, `candle_time`, `ts` |
| open/high/low/close | canonical names, single letters, `*_price` |
| volume | `volume`, `vol`, `v`, `traded_volume` |
| open interest | `open_interest`, `openinterest`, `oi` |
| instrument | `instrument`, `symbol`, `ticker`, `tradingsymbol` |
| exchange | `exchange`, `segment` |

Filenames such as `NIFTY TOP 20 EW_5minute.csv` and `BHARATBOND-APR30_60minute.csv`
provide candidate instrument/interval metadata. Contents override missing filename metadata and are
cross-checked against it. Conflicts or multiple matching columns require explicit correction rather
than a guess.

Naive timestamps are localized to the dataset timezone (default `Asia/Kolkata`) and receive a
`timezone_ambiguous` warning. DST ambiguity/localization failure is blocking.

## Validation

Issues use `info`, `warning`, `error`, or `fatal`. Errors and fatal issues block normalization;
warnings remain visible in the manifest. Suspicious rows are never deleted automatically.

Checks include required columns, timestamps, order, duplicates, numeric/non-negative prices,
OHLC relationships, negative volume, interval gaps/irregularity, flat candles, all-zero volume,
weekend rows, incomplete intraday sessions, timezone ambiguity, and metadata conflicts.

All-zero volume is represented by:

```json
{"volume_available":false,"volume_interpretation":"unavailable"}
```

Every normalized volume value is then `null`; no synthetic volume is inferred.

## Canonical Parquet columns

`instrument`, `exchange`, `interval`, `timestamp`, `open`, `high`, `low`, `close`, `volume`,
`open_interest`, `source_file`, `dataset_id`, `session_date`, `is_session_complete`.

Arrow stores timezone metadata on timestamps and decimal values as decimal types. Parquet output is
Zstandard-compressed. A raw SHA-256 plus canonical metadata forms the stable 24-character dataset ID.
Manifest replacement is atomic.
