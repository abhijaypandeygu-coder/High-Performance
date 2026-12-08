# M03.02 | Price-Level Management — Architecture

## Overview

M03.02 (`lob::order_book::levels`) manages price-level lifecycle, checked integer aggregate quantities, active order counts, zero-quantity cleanup, and queue-consistency validation directly on top of M03.01 `BidSide` and `AskSide`.

- **No duplicate side index**: `PriceLevelManager` mutates `BidSide` and `AskSide` via controlled `friend` access, preserving descending bid and ascending ask ordering.
- **M03.03 Contract**: `IOrderQueue` (`src/order_book/queues/order_queue_interface.hpp`) provides `empty()`, `size()`, `recompute_aggregate_quantity()`, and `contains(OrderId)` for validation and cleanup.
- **Checked Arithmetic**: All `Quantity` (`std::uint64_t`) and `OrderCount` (`std::uint64_t`) updates check for overflow and underflow before mutating state.
- **Zero-Quantity Cleanup**: Levels are removed only when `aggregate_quantity == 0 && order_count == 0 && (queue == nullptr || queue->empty())`.
