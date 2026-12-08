#pragma once

#include <cstdint>
#include <string>

#include "order_book/core/price_tick.hpp"
#include "order_book/queues/order_handle.hpp"
#include "order_book/queues/order_queue_manager.hpp"
#include "order_book/sides/ask_side.hpp"
#include "order_book/sides/bid_side.hpp"
#include "order_book/sides/side_types.hpp"
#include "order_book/validation/invariant_types.hpp"

namespace lob::order_book::validation {

/// Read-only book invariant validator over M03.01–M03.03 structures.
/// Reports all structural, quantity, ordering, reference, and queue violations
/// without mutating or repairing the book.
class BookInvariantValidator {
public:
    /// Full-book invariant validation across bids, asks, queues, and order index.
    InvariantValidationResult validate_full(
        const sides::BidSide& bids,
        const sides::AskSide& asks,
        const queues::OrderQueueManager& queue_mgr,
        std::uint64_t book_state_version = 0,
        const std::string& instrument_id = {}) const;

    /// Targeted single price-level invariant validation.
    InvariantValidationResult validate_level(
        const sides::BidSide& bids,
        const sides::AskSide& asks,
        sides::BookSide side,
        core::PriceTick price,
        std::uint64_t book_state_version = 0,
        const std::string& instrument_id = {}) const;

    /// Targeted single-order reference & queue-membership validation.
    InvariantValidationResult validate_order(
        const queues::OrderQueueManager& queue_mgr,
        queues::OrderHandle handle,
        std::uint64_t book_state_version = 0,
        const std::string& instrument_id = {}) const;

    /// Evaluates whether validation should run for a given mutation count under policy.
    static bool should_validate_on_mutation(
        const InvariantValidationPolicy& policy,
        std::uint64_t mutation_count) noexcept;
};

} // namespace lob::order_book::validation
