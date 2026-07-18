# Architecture

## Boundaries

- `datasets`: filesystem adapters, schema inference, quality validation, Parquet normalization,
  atomic manifests, and registry.
- `replay`: transport-independent clocks, scheduling, session state machine, bounded fan-out, manager,
  and provider protocol.
- `api`: FastAPI REST/WebSocket adapters and JSON serialization.
- `cli`: local adapter over the same registry, normalizer, reader, and manager.

`ReplaySession` owns all mutable replay state. `ReplayManager` is the only session collection and is
stored in FastAPI application state. No module-level replay registry exists.

## Ordering and isolation

Normalized rows are ordered by `(timestamp, instrument casefold, dataset_id)`. Timestamp-equal rows
are emitted as a complete group before the replay clock advances. Sequence numbers are assigned only
at emission and remain increasing after seek operations.

The reader may load/index future rows privately. Public session views expose only request metadata,
counts, state, and the last emitted market timestamp—never future OHLCV values. Seek clears current
visible market time before the new position emits.

## Backpressure

Every subscriber has a bounded `asyncio.Queue`. Publishing awaits queue capacity for every connected
subscriber; no message is dropped. A slow consumer therefore slows the replay rather than increasing
memory without bound. Disconnect removes and drains that subscriber queue so pending publishers can
continue. Application shutdown stops active replay tasks.

This is strict fan-out backpressure. For high fan-out production workloads, a future policy may allow
explicitly configured subscriber timeouts or durable buffering; neither is silently enabled here.

## Clocks

Domain code uses an injected `ReplayClock`, backed by `SystemClock` or `TestClock`. Historical market
time and wall-clock emission time are separate. `datetime.now()` is confined to `SystemClock` and
logging, outside scheduling/session decisions.
