#include "order_book/queries/order_book_queries.hpp"

namespace lob::order_book::queries {

namespace {

DepthLevelView to_view(const sides::PriceLevel& lvl) noexcept {
    return DepthLevelView{lvl.price, lvl.aggregate_quantity, lvl.order_count};
}

template <typename Side>
QuantityResult checked_total(const Side& side) noexcept {
    core::Quantity total = 0;
    for (const auto& [price, lvl] : side) {
        (void)price;
        if (__builtin_add_overflow(total, lvl.aggregate_quantity, &total)) {
            return {BookQueryError::QuantityOverflow, 0};
        }
    }
    return {BookQueryError::None, total};
}

template <typename Side>
void collect_top_n(const Side& side, std::size_t n, std::vector<DepthLevelView>& out) {
    out.reserve(n < side.level_count() ? n : side.level_count());
    std::size_t taken = 0;
    for (auto it = side.begin(); it != side.end() && taken < n; ++it, ++taken) {
        out.push_back(to_view(it->second));
    }
}

} // namespace

std::optional<BestPriceView> OrderBookQueries::best_bid() const noexcept {
    if (bids_.empty()) return std::nullopt;
    const auto& lvl = bids_.begin()->second;
    return BestPriceView{lvl.price, lvl.aggregate_quantity, lvl.order_count};
}

std::optional<BestPriceView> OrderBookQueries::best_ask() const noexcept {
    if (asks_.empty()) return std::nullopt;
    const auto& lvl = asks_.begin()->second;
    return BestPriceView{lvl.price, lvl.aggregate_quantity, lvl.order_count};
}

BookMarketState OrderBookQueries::market_state() const noexcept {
    const bool b = !bids_.empty();
    const bool a = !asks_.empty();
    if (!b && !a) return BookMarketState::Empty;
    if (!b || !a) return BookMarketState::OneSided;
    const auto bid = bids_.begin()->first;
    const auto ask = asks_.begin()->first;
    if (ask > bid) return BookMarketState::Normal;
    if (ask == bid) return BookMarketState::Locked;
    return BookMarketState::Crossed;
}

SpreadResult OrderBookQueries::spread() const noexcept {
    SpreadResult r;
    r.market_state = market_state();
    if (bids_.empty() && asks_.empty()) { r.error = BookQueryError::BothSidesEmpty; return r; }
    if (bids_.empty()) { r.error = BookQueryError::EmptyBidSide; return r; }
    if (asks_.empty()) { r.error = BookQueryError::EmptyAskSide; return r; }
    r.best_bid = bids_.begin()->first;
    r.best_ask = asks_.begin()->first;
    if (__builtin_sub_overflow(r.best_ask, r.best_bid, &r.spread_ticks)) {
        r.error = BookQueryError::QuantityOverflow;
        r.spread_ticks = 0;
    }
    return r;
}

MidPriceResult OrderBookQueries::mid_price() const noexcept {
    MidPriceResult r;
    r.market_state = market_state();
    if (bids_.empty() && asks_.empty()) { r.error = BookQueryError::BothSidesEmpty; return r; }
    if (bids_.empty()) { r.error = BookQueryError::EmptyBidSide; return r; }
    if (asks_.empty()) { r.error = BookQueryError::EmptyAskSide; return r; }
    const std::int64_t bid = bids_.begin()->first;
    const std::int64_t ask = asks_.begin()->first;
    std::int64_t sum = 0;
    if (__builtin_add_overflow(bid, ask, &sum)) {
        r.error = BookQueryError::QuantityOverflow;
        return r;
    }
    if (sum % 2 == 0) {
        r.mid = MidPrice{sum / 2, 1};
    } else {
        r.mid = MidPrice{sum, 2};
    }
    return r;
}

DepthResult OrderBookQueries::top_n_depth(std::size_t n, DepthSide side) const {
    DepthResult r;
    if (n == 0) { r.error = BookQueryError::InvalidDepthRequest; return r; }
    if (side == DepthSide::Bid || side == DepthSide::Both) collect_top_n(bids_, n, r.depth.bids);
    if (side == DepthSide::Ask || side == DepthSide::Both) collect_top_n(asks_, n, r.depth.asks);
    return r;
}

std::optional<DepthLevelView> OrderBookQueries::depth_at_price(
    sides::BookSide side, core::PriceTick price) const noexcept {
    const sides::PriceLevel* lvl = (side == sides::BookSide::Bid)
        ? bids_.find_level(price) : asks_.find_level(price);
    if (!lvl) return std::nullopt;
    return to_view(*lvl);
}

std::optional<core::OrderCount> OrderBookQueries::order_count_at_price(
    sides::BookSide side, core::PriceTick price) const noexcept {
    const sides::PriceLevel* lvl = (side == sides::BookSide::Bid)
        ? bids_.find_level(price) : asks_.find_level(price);
    if (!lvl) return std::nullopt;
    return lvl->order_count;
}

QuantityResult OrderBookQueries::total_visible_bid_quantity() const noexcept {
    return checked_total(bids_);
}

QuantityResult OrderBookQueries::total_visible_ask_quantity() const noexcept {
    return checked_total(asks_);
}

BookSummary OrderBookQueries::summary() const noexcept {
    BookSummary s;
    s.best_bid = best_bid();
    s.best_ask = best_ask();
    s.market_state = market_state();
    if (auto sp = spread(); sp.ok()) s.spread_ticks = sp.spread_ticks;
    if (auto mp = mid_price(); mp.ok()) s.mid_price = mp.mid;
    return s;
}

} // namespace lob::order_book::queries
