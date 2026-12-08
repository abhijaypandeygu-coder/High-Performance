# M04.04 | Partial & Multi-Fill Execution — Architecture

## Overview

M04.04 (`lob::matching_engine::fill_accounting`) provides overfill-safe, idempotent partial and multi-fill execution accounting across individual fills, child orders, and parent orders.

- **Idempotency & Deduplication**: `ExecutionAccountingEngine` tracks applied `fill_id`s in `seen_fill_ids_` and rejects duplicates atomically without double-counting.
- **Overfill Prevention**: Validates `fill_id != 0`, `execution_quantity > 0`, `execution_quantity <= order.remaining_quantity`, and `execution_quantity <= parent.remaining_quantity` before any state mutation.
- **Exact Notional & VWAP**: Preserves individual fill prices and accumulates `cumulative_notional` in `__int128`, exposing `ExecutionVwap`.
- **Parent-Child Aggregation**: Tracks `authorized_quantity`, `filled_quantity`, `remaining_quantity`, `cancelled_quantity`, `rejected_quantity`, `filled_child_order_count`, and `completion_percentage()` for M07 integration.
- **Reconciliation**: `reconcile_order(order_id)` verifies `filled_quantity == sum(fills)` and `authorized == filled + cancelled + remaining`.
