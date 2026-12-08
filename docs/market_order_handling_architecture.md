# M04.02 | Market Order Handling — Architecture

## Overview

M04.02 (`lob::matching_engine::market_order_handling`) processes incoming market buy and sell orders against opposing-side resting liquidity in M03.01–M03.06 without inventing a limit price or ever resting unfilled remainders.

- **Shared Consumption Path**: `MarketOrderHandler::execute()` consumes `AskSide` (ascending) for buys and `BidSide` (descending) for sells, taking the FIFO head at each level via `OrderQueueManager::level_head()` and `apply_fill()`.
- **Exact VWAP Accounting**: Accumulates $\sum P_i Q_i$ in `__int128` and exposes `ExecutionVwap{notional_numerator, quantity_denominator}` with overflow detection.
- **Unfilled Remainder & Cancel-Remainder Policy**: Maintains $Q_{\text{requested}} = Q_{\text{executed}} + Q_{\text{remaining}}$ and cancels any remainder under `RemainderDecision::CancelRemainder` (or rejects when unfilled under `RejectIfUnfilled`).
- **Integration**: Produces `PendingFill` records for M04.05 Trade Generation and advances `BookStateVersionManager` per committed fill, with optional M03.06 post-execution invariant validation.
