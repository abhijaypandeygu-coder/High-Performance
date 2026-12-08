# M04.05 | Trade Generation — Architecture

## Overview

M04.05 (`lob::matching_engine::trade_generation`) converts validated M04.04 `FillRecord`s into immutable `TradeRecord`s, publishes `TradeGeneratedEvent`s only after commitment, and maintains an append-only `TradeAuditRecord` log.

- **Deterministic Trade IDs**: `TradeIdAllocator` generates `<session_id>:<instrument_id>:<sequence>` with overflow detection and checkpoint restoration.
- **Maker/Taker & Instrument Validation**: Enforces non-zero, distinct maker/taker IDs, non-empty `instrument_id`, positive `execution_quantity`, and optional strict timestamp presence.
- **1-to-1 Fill Deduplication**: `by_fill_id_` guarantees each accepted `fill_id` produces at most one authoritative `TradeRecord`.
- **Commit-Before-Publish & Idempotent Retry**: Trades are committed before `ITradeEventSink::publish()`; failed publications are queued for `retry_failed_publications()` without losing or duplicating committed trades.
