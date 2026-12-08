#pragma once

#include <cstdint>

#include "matching_engine/limit_order_matching/matching_types.hpp"
#include "order_book/queues/order_queue_manager.hpp"
#include "order_book/sides/ask_side.hpp"
#include "order_book/sides/bid_side.hpp"
#include "order_book/snapshot/state_version_manager.hpp"
#include "order_book/validation/book_invariant_validator.hpp"
#include "order_book/validation/invariant_types.hpp"

namespace lob::matching_engine::limit_order_matching {

/// Deterministic, price-protected limit order matcher operating on M03.01–M03.06
/// order-book structures. Enforces buy/sell crossing rules, FIFO price-time priority,
/// GTC/IOC/FOK time-in-force semantics, and optional M03.06 post-mutation invariant checks.
class LimitOrderMatcher {
public:
    explicit LimitOrderMatcher(
        order_book::validation::InvariantValidationPolicy validation_policy = {}) noexcept;

    MatchingResult match(
        const IncomingLimitOrder& order,
        order_book::sides::BidSide& bids,
        order_book::sides::AskSide& asks,
        order_book::queues::OrderQueueManager& queue_mgr,
        order_book::snapshot::BookStateVersionManager& version_mgr);

    std::uint64_t next_matching_sequence() const noexcept { return next_match_seq_; }

private:
    bool has_sufficient_fok_liquidity(
        const IncomingLimitOrder& order,
        const order_book::sides::BidSide& bids,
        const order_book::sides::AskSide& asks) const noexcept;

    order_book::validation::InvariantValidationPolicy validation_policy_;
    std::uint64_t next_match_seq_{1};
};

} // namespace lob::matching_engine::limit_order_matching
