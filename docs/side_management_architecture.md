# M03.01 | Bid-Side & Ask-Side Management — Architecture

## Overview

M03.01 establishes the independent bid-side and ask-side price-level containers for **M03 | Limit Order Book Core** (`lob::order_book::sides`).

- **`BidSide`**: Maintains buy-side price levels in **descending** price priority (`std::map<PriceTick, PriceLevel, std::greater<PriceTick>>`). `best_bid()` returns the highest active bid price in $O(1)$ via `begin()`.
- **`AskSide`**: Maintains sell-side price levels in **ascending** price priority (`std::map<PriceTick, PriceLevel, std::less<PriceTick>>`). `best_ask()` returns the lowest active ask price in $O(1)$ via `begin()`.
- **`PriceTick`**: `std::int64_t` integer tick representation (`lob::order_book::core::PriceTick`), matching M01.05 `price_ticks`. No floating-point keys are used.
- **`PriceLevel`**: Minimal placeholder (`{ PriceTick price }`) ready for M03.02/M03.03 extension.

## Complexity

| Operation | Complexity |
|---|---|
| `insert_level(PriceTick)` | $O(\log N)$ |
| `remove_level(PriceTick)` | $O(\log N)$ |
| `contains(PriceTick)` / `find_level(PriceTick)` | $O(\log N)$ |
| `best_bid()` / `best_ask()` | $O(1)$ |
| Full-side traversal (`begin()`..`end()`) | $O(N)$ |

## Integration Notes for M03.02–M03.06

- Duplicate insertions return `SideOperationStatus::DuplicateLevel` without overwriting.
- Missing removals return `SideOperationStatus::LevelNotFound` without mutating state.
- Empty sides return `std::nullopt` from `best_bid()` / `best_ask()`.
- Read-only `const_iterator` traversal prevents external mutation of price keys.
