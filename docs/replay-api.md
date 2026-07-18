# Replay API

## REST

The service exposes `/health`, dataset endpoints under `/api/v1/datasets`, and replay endpoints under
`/api/v1/replays`. Errors use:

```json
{"error":{"code":"invalid_state_transition","message":"...","details":{}}}
```

Create and start a replay:

```bash
curl -X POST http://127.0.0.1:8000/api/v1/replays \
  -H "content-type: application/json" \
  -d '{"dataset_ids":["DATASET_ID"],"mode":"accelerated","speed":60}'
curl -X POST http://127.0.0.1:8000/api/v1/replays/REPLAY_ID/start
```

Seek is accepted only in `created` or `paused`. Step is accepted only for a running `step` replay.
Invalid state transitions return HTTP 409. Session capacity returns 429; invalid datasets/requests
return 422.

## Modes

- `realtime`: wait the original historical delta.
- `accelerated`: wait historical delta divided by `speed` (`speed > 1`).
- `maximum`: emit deterministically as quickly as bounded consumers accept events.
- `step`: emit one timestamp group per explicit `POST .../step`.

## WebSocket

Connect to `ws://127.0.0.1:8000/api/v1/replays/{replay_id}/stream` before or after start. Messages are
JSON `MarketEvent` or lifecycle objects. The JSON serializer is isolated so Protobuf can be added.

Buffering semantics are deliberately strict: a new connection receives no earlier market or
lifecycle events. It receives only messages published after its subscription. Slow connections apply
backpressure through a bounded queue. Disconnects unregister the consumer without stopping other
subscribers or the replay.

Lifecycle types are `replay.started`, `replay.paused`, `replay.resumed`, `replay.seeked`,
`replay.completed`, `replay.stopped`, and `replay.failed`.

## Future-data guarantee

At replay time `T`, only events with `market_time <= T` have been published. Session views expose the
last emitted timestamp but no candle values or future records. End bounds are inclusive; later rows
are filtered before session construction. Seek clears visible market time and does not expose the
target row until it is emitted.
