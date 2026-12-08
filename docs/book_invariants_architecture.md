# M03.06 | Book Invariant Validation — Architecture

## Overview

M03.06 (`lob::order_book::validation`) provides strictly read-only structural and logical invariant validation across M03.01–M03.05 without duplicating order registries or mutating book state.

- **`BookInvariantValidator::validate_full(...)`**: Performs a single-pass verification of:
  - Bid descending / Ask ascending price ordering and best-bid / best-ask consistency.
  - Empty active price-level detection (`aggregate_quantity == 0 || order_count == 0 || queue->empty()`).
  - Per-level checked aggregate quantity sum, order-count matching, and side-wide overflow detection.
  - Bounded queue traversal (`max_steps = queue->size() + 1`), head/tail verification, FIFO priority ordering, duplicate order detection, order side/price matching, and bidirectional `OrderIndex` ↔ `OrderQueue` consistency.
- **Targeted & Policy-Driven Modes**: `validate_level(...)`, `validate_order(...)`, and `should_validate_on_mutation(policy, mutation_count)` support `Disabled`, `Targeted`, `Full`, and `Periodic` validation modes.
