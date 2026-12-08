#pragma once

#include <cstddef>
#include <optional>

#include "order_book/queries/query_types.hpp"
#include "order_book/sides/ask_side.hpp"
#include "order_book/sides/bid_side.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::order_book::queries {

/// Strictly read-only query layer over M03.01 BidSide/AskSide, reading
/// M03.02 aggregates (aggregate_quantity, order_count) stored on each PriceLevel.
/// Holds const references only; never mutates, caches, or repairs book state.
class OrderBookQueries {
public:
    OrderBookQueries(const sides::BidSide& bids, const sides::AskSide& asks) noexcept
        : bids_(bids), asks_(asks) {}

    std::optional<BestPriceView> best_bid() const noexcept;   // O(1)
    std::optional<BestPriceView> best_ask() const noexcept;   // O(1)

    BookMarketState market_state() const noexcept;            // O(1)
    SpreadResult spread() const noexcept;                     // O(1), checked
    MidPriceResult mid_price() const noexcept;                // O(1), exact rational

    /// Top-N levels per requested side. N == 0 -> InvalidDepthRequest.  O(N)
    DepthResult top_n_depth(std::size_t n, DepthSide side) const;

    std::optional<DepthLevelView> depth_at_price(
        sides::BookSide side, core::PriceTick price) const noexcept;       // O(log L)

    std::optional<core::OrderCount> order_count_at_price(
        sides::BookSide side, core::PriceTick price) const noexcept;       // O(log L)

    /// Checked sums of displayed aggregate quantity. O(L). Empty side -> value 0, ok.
    QuantityResult total_visible_bid_quantity() const noexcept;
    QuantityResult total_visible_ask_quantity() const noexcept;

    BookSummary summary() const noexcept;

private:
    const sides::BidSide& bids_;
    const sides::AskSide& asks_;
};

} // namespace lob::order_book::queries
