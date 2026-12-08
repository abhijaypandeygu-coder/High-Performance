# M04.03 | Price-Time Priority — Architecture

## Overview

M04.03 (`lob::matching_engine::price_time_priority`) defines and enforces deterministic price-time ordering semantics across M03 and M04 without duplicating order-book or queue storage.

- **Best-Price Selection & Price Priority**: `OrderPriorityEngine::best_opposing_price()` / `best_opposing_head()` query M03.01 `BidSide`/`AskSide` and M03.03 `OrderQueueManager` directly in $O(1)$.
- **Deterministic Sequence Allocation**: `PrioritySequenceAllocator` issues monotonic `(epoch, sequence)` `PriorityKey`s with overflow detection and checkpoint restoration.
- **Same-Price Time Priority & Tie-Breaking**: `PriceTimePriorityPolicy::compare_same_price()` orders by `PriorityKey` first and breaks exact ties deterministically by `OrderId` (never pointer addresses or wall-clock time).
- **Extensible Venue Policy Framework**: `IOrderPriorityPolicy` and `PriorityPolicyFactory::create()` support `PriceTime` and explicitly reject unimplemented policies (`ProRata`, `SizeTime`, `VenueCustom`) without silent fallback.
