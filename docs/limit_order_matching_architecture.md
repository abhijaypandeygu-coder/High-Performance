# M04.01 | Limit Order Matching — Architecture

## Overview

M04.01 (`lob::matching_engine::limit_order_matching`) implements deterministic, price-protected limit order matching directly on top of M03.01–M03.06 without duplicating order-book storage.

- **Crossing & Price Protection**: Buy orders sweep `AskSide` (`best_ask <= limit_price`) and sell orders sweep `BidSide` (`best_bid >= limit_price`). Execution always occurs at the resting order's price.
- **Price-Time Priority**: Best opposing price levels are consumed first; within each level, `OrderQueueManager::level_head()` provides FIFO head priority.
- **Residual & Time-in-Force**:
  - `GTC`: rests unexecuted residual at `limit_price` via `OrderQueueManager::insert_order()`.
  - `IOC`: executes available liquidity within limit and cancels unexecuted residual.
  - `FOK`: performs a deterministic preflight scan (`has_sufficient_fok_liquidity()`) and executes all-or-nothing with zero book mutation on rejection.
- **Pending Fills & Versioning**: Produces `PendingFill` records for M04.05 Trade Generation and advances `BookStateVersionManager` once per committed fill/insert mutation, with optional M03.06 post-mutation invariant checks.
