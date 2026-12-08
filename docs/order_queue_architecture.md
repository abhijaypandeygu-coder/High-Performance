# M03.03 | Order Queue Management — Architecture

## Overview

M03.03 (`lob::order_book::queues`) implements per-price-level FIFO order queues, generation-protected order handles, and transactional integration with M03.02 `PriceLevelManager`.

- **`OrderQueue`** (implements `IOrderQueue`): One independent FIFO queue per active price level backed by `std::list<RestingOrder>` + `std::unordered_map<OrderId, iterator>` for $O(1)$ tail insert, $O(1)$ arbitrary removal, $O(1)$ head/tail/size access, and $O(N)$ on-demand 1-based queue-position queries.
- **`OrderIndex`**: Global active-order index with monotonic generation counters (`OrderHandle{order_id, generation}`), preventing stale handles from referencing deleted or re-inserted orders and ensuring each order belongs to at most one active queue.
- **`OrderQueueManager`**: Transactionally coordinates `PriceLevelManager` (M03.02), per-level `OrderQueue`, and `OrderIndex`, with automatic rollback on failure and empty-level cleanup on last-order removal.
- **`VenuePriorityPolicy`**: Configurable venue priority rules for partial fills and order replacements (M05 integration point).
