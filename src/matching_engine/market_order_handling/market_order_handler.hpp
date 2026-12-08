#pragma once

#include <cstdint>

#include "matching_engine/market_order_handling/market_order_types.hpp"
#include "order_book/queues/order_queue_manager.hpp"
#include "order_book/sides/ask_side.hpp"
#include "order_book/sides/bid_side.hpp"
#include "order_book/snapshot/state_version_manager.hpp"
#include "order_book/validation/book_invariant_validator.hpp"
#include "order_book/validation/invariant_types.hpp"

namespace lob::matching_engine::market_order_handling {

/// Deterministic market-order execution handler operating on M03.01–M03.06.
/// Shares opposing-liquidity consumption logic for buys and sells, enforces
/// price-time priority, computes exact VWAP, and never rests unfilled remainders.
class MarketOrderHandler {
public:
    explicit MarketOrderHandler(
        order_book::validation::InvariantValidationPolicy validation_policy = {}) noexcept;

    MarketExecutionResult execute(
        const MarketOrderRequest& request,
        order_book::sides::BidSide& bids,
        order_book::sides::AskSide& asks,
        order_book::queues::OrderQueueManager& queue_mgr,
        order_book::snapshot::BookStateVersionManager& version_mgr);

    std::uint64_t next_matching_sequence() const noexcept { return next_match_seq_; }

private:
    order_book::validation::InvariantValidationPolicy validation_policy_;
    std::uint64_t next_match_seq_{1};
};

} // namespace lob::matching_engine::market_order_handling
