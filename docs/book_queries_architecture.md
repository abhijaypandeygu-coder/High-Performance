# M03.04 | Order Book Queries — Architecture

## Overview

M03.04 (`lob::order_book::queries`) provides a strictly read-only query layer over M03.01 `BidSide`/`AskSide` and M03.02 `PriceLevel` aggregates without duplicating indexes or mutating book state.

- **`best_bid()` / `best_ask()`**: $O(1)$ retrieval via `begin()` on `BidSide` / `AskSide`.
- **`market_state()` / `spread()` / `mid_price()`**: $O(1)$ checked integer arithmetic, explicitly reporting `Empty`, `OneSided`, `Normal`, `Locked`, and `Crossed` states, and preserving half-tick midpoints as exact `MidPrice{numerator, denominator}` (`denominator` in `{1, 2}`).
- **`top_n_depth(n, side)`**: $O(N)$ direct iteration over ordered sides without copying the full book.
- **`depth_at_price(side, price)` / `order_count_at_price(side, price)`**: $O(\log L)$ lookup via `find_level`.
- **`total_visible_bid_quantity()` / `total_visible_ask_quantity()`**: $O(L)$ checked integer summation with overflow detection.
