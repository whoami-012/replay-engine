# Future Upstox adapter

`UpstoxMarketDataProvider` will implement the existing protocol:

```python
class MarketDataProvider(Protocol):
    async def stream(self, subscription: MarketSubscription) -> AsyncIterator[MarketEvent]: ...
```

The adapter should map completed Upstox candles to the canonical immutable `MarketEvent`, including
timezone-aware `market_time`, system `emitted_at`, monotonic per-subscription sequence, `Decimal`
prices, instrument/exchange/interval, and a provider-specific source dataset identifier. It must not
emit forming candles as `candle.closed`.

Downstream StockPilot consumers depend only on the protocol and model, not FastAPI or Upstox SDK
types. Provider selection belongs in composition/configuration. Reconnection, broker subscription
limits, heartbeat handling, token refresh, sequence-gap detection, and raw message validation stay
inside the future adapter. No trading or order APIs belong in this interface.
