#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"

namespace lob::order_book::queries {

enum class BookMarketState : std::uint8_t {
    Empty = 0,
    OneSided = 1,
    Normal = 2,
    Locked = 3,
    Crossed = 4
};

enum class DepthSide : std::uint8_t { Bid = 0, Ask = 1, Both = 2 };

enum class BookQueryError : std::uint8_t {
    None = 0,
    EmptyBidSide,
    EmptyAskSide,
    BothSidesEmpty,
    LevelNotFound,
    InvalidSide,
    InvalidPrice,
    InvalidDepthRequest,
    QuantityOverflow,
    InconsistentBookState
};

struct BestPriceView {
    core::PriceTick price{0};
    core::Quantity aggregate_quantity{0};
    core::OrderCount order_count{0};
};

struct DepthLevelView {
    core::PriceTick price{0};
    core::Quantity aggregate_quantity{0};
    core::OrderCount order_count{0};
    bool operator==(const DepthLevelView&) const noexcept = default;
};

struct MarketDepthView {
    std::vector<DepthLevelView> bids;
    std::vector<DepthLevelView> asks;
};

/// Exact rational mid-price: numerator / denominator, denominator in {1, 2}.
struct MidPrice {
    std::int64_t numerator{0};
    std::uint64_t denominator{1};
    double to_double() const noexcept {
        return static_cast<double>(numerator) / static_cast<double>(denominator);
    }
    bool operator==(const MidPrice&) const noexcept = default;
};

struct SpreadResult {
    BookQueryError error{BookQueryError::None};
    BookMarketState market_state{BookMarketState::Empty};
    core::PriceTick best_bid{0};
    core::PriceTick best_ask{0};
    std::int64_t spread_ticks{0};
    bool ok() const noexcept { return error == BookQueryError::None; }
};

struct MidPriceResult {
    BookQueryError error{BookQueryError::None};
    BookMarketState market_state{BookMarketState::Empty};
    MidPrice mid{};
    bool ok() const noexcept { return error == BookQueryError::None; }
};

struct QuantityResult {
    BookQueryError error{BookQueryError::None};
    core::Quantity value{0};
    bool ok() const noexcept { return error == BookQueryError::None; }
};

struct DepthResult {
    BookQueryError error{BookQueryError::None};
    MarketDepthView depth{};
    bool ok() const noexcept { return error == BookQueryError::None; }
};

struct BookSummary {
    std::optional<BestPriceView> best_bid;
    std::optional<BestPriceView> best_ask;
    std::optional<std::int64_t> spread_ticks;
    std::optional<MidPrice> mid_price;
    BookMarketState market_state{BookMarketState::Empty};
};

} // namespace lob::order_book::queries
