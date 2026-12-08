#include "matching_engine/price_time_priority/order_priority_engine.hpp"

#include <stdexcept>

namespace lob::matching_engine::price_time_priority {

OrderPriorityEngine::OrderPriorityEngine(PriorityPolicyConfig config) {
    auto created = PriorityPolicyFactory::create(config);
    if (!created.ok || !created.policy) {
        throw std::invalid_argument(created.error_message);
    }
    policy_ = std::move(created.policy);
}

std::optional<order_book::core::PriceTick> OrderPriorityEngine::best_opposing_price(
    const order_book::sides::BidSide& bids,
    const order_book::sides::AskSide& asks,
    order_book::sides::BookSide incoming_side) const noexcept {
    return (incoming_side == order_book::sides::BookSide::Bid)
        ? asks.best_ask()
        : bids.best_bid();
}

std::optional<order_book::queues::OrderView> OrderPriorityEngine::best_opposing_head(
    const order_book::sides::BidSide& bids,
    const order_book::sides::AskSide& asks,
    const order_book::queues::OrderQueueManager& queue_mgr,
    order_book::sides::BookSide incoming_side) const noexcept {
    const auto best_p = best_opposing_price(bids, asks, incoming_side);
    if (!best_p.has_value()) {
        return std::nullopt;
    }
    const auto opposing_side = (incoming_side == order_book::sides::BookSide::Bid)
        ? order_book::sides::BookSide::Ask
        : order_book::sides::BookSide::Bid;
    return queue_mgr.level_head(opposing_side, *best_p);
}

PriorityAssignmentResult OrderPriorityEngine::assign_new_priority(
    order_book::core::OrderId order_id) {
    PriorityAssignmentResult res;
    res.order_id = order_id;
    res.policy_id = policy_->policy_id();
    res.disposition = PriorityDisposition::AssignNew;

    if (order_id == 0) {
        res.ok = false;
        res.error_message = "Cannot assign priority to zero order_id";
        return res;
    }

    auto key_opt = allocator_.allocate();
    if (!key_opt.has_value()) {
        res.ok = false;
        res.error_message = "Priority sequence allocator exhausted";
        return res;
    }

    res.assigned_key = *key_opt;
    res.epoch = allocator_.epoch();
    return res;
}

PriorityDisposition OrderPriorityEngine::evaluate_modification(
    ModificationEventType event) const noexcept {
    return policy_->evaluate_modification(event);
}

PriorityComparisonResult OrderPriorityEngine::compare_same_price(
    order_book::core::OrderId lhs_id,
    order_book::queues::PriorityKey lhs_key,
    order_book::core::OrderId rhs_id,
    order_book::queues::PriorityKey rhs_key) const {
    return policy_->compare_same_price(lhs_id, lhs_key, rhs_id, rhs_key);
}

bool OrderPriorityEngine::is_better_price(
    order_book::sides::BookSide side,
    order_book::core::PriceTick lhs,
    order_book::core::PriceTick rhs) const noexcept {
    return policy_->is_better_price(side, lhs, rhs);
}

} // namespace lob::matching_engine::price_time_priority
