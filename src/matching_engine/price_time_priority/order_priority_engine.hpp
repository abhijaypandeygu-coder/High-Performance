#pragma once

#include <memory>
#include <optional>

#include "matching_engine/price_time_priority/order_priority_policy.hpp"
#include "matching_engine/price_time_priority/priority_sequence_allocator.hpp"
#include "matching_engine/price_time_priority/priority_types.hpp"
#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/queues/order_node.hpp"
#include "order_book/queues/order_queue_manager.hpp"
#include "order_book/sides/ask_side.hpp"
#include "order_book/sides/bid_side.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::matching_engine::price_time_priority {

/// Coordinates best-price selection, price-time priority comparisons,
/// deterministic priority assignment, and modification priority rules.
class OrderPriorityEngine {
public:
    explicit OrderPriorityEngine(PriorityPolicyConfig config = {});

    /// Queries the best opposing price level without scanning or copying the book.
    std::optional<order_book::core::PriceTick> best_opposing_price(
        const order_book::sides::BidSide& bids,
        const order_book::sides::AskSide& asks,
        order_book::sides::BookSide incoming_side) const noexcept;

    /// Queries the highest-priority resting order at the best opposing price level.
    std::optional<order_book::queues::OrderView> best_opposing_head(
        const order_book::sides::BidSide& bids,
        const order_book::sides::AskSide& asks,
        const order_book::queues::OrderQueueManager& queue_mgr,
        order_book::sides::BookSide incoming_side) const noexcept;

    /// Assigns a deterministic monotonic PriorityKey for a newly eligible resting order.
    PriorityAssignmentResult assign_new_priority(order_book::core::OrderId order_id);

    /// Evaluates priority disposition for a lifecycle modification event.
    PriorityDisposition evaluate_modification(ModificationEventType event) const noexcept;

    /// Compares two same-price orders under the active priority policy.
    PriorityComparisonResult compare_same_price(
        order_book::core::OrderId lhs_id,
        order_book::queues::PriorityKey lhs_key,
        order_book::core::OrderId rhs_id,
        order_book::queues::PriorityKey rhs_key) const;

    bool is_better_price(
        order_book::sides::BookSide side,
        order_book::core::PriceTick lhs,
        order_book::core::PriceTick rhs) const noexcept;

    PrioritySequenceAllocator& allocator() noexcept { return allocator_; }
    const PrioritySequenceAllocator& allocator() const noexcept { return allocator_; }
    const IOrderPriorityPolicy& policy() const noexcept { return *policy_; }

private:
    std::unique_ptr<IOrderPriorityPolicy> policy_;
    PrioritySequenceAllocator allocator_;
};

} // namespace lob::matching_engine::price_time_priority
