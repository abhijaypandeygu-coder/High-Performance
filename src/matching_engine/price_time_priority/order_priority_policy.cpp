#include "matching_engine/price_time_priority/order_priority_policy.hpp"

namespace lob::matching_engine::price_time_priority {

PriceTimePriorityPolicy::PriceTimePriorityPolicy(PriorityPolicyConfig config)
    : config_(std::move(config)) {}

bool PriceTimePriorityPolicy::is_better_price(
    order_book::sides::BookSide side,
    order_book::core::PriceTick lhs,
    order_book::core::PriceTick rhs) const noexcept {
    return (side == order_book::sides::BookSide::Bid) ? (lhs > rhs) : (lhs < rhs);
}

PriorityComparisonResult PriceTimePriorityPolicy::compare_same_price(
    order_book::core::OrderId lhs_id,
    order_book::queues::PriorityKey lhs_key,
    order_book::core::OrderId rhs_id,
    order_book::queues::PriorityKey rhs_key) const {
    PriorityComparisonResult res;
    res.applied_policy_id = config_.policy_id;
    res.applied_policy_version = config_.policy_version;

    if (lhs_key < rhs_key) {
        res.higher_order_id = lhs_id;
        res.lower_order_id = rhs_id;
        return res;
    }
    if (rhs_key < lhs_key) {
        res.higher_order_id = rhs_id;
        res.lower_order_id = lhs_id;
        return res;
    }

    res.is_tie = true;
    res.tie_broken_by_order_id = config_.tie_break_by_order_id;
    if (lhs_id <= rhs_id) {
        res.higher_order_id = lhs_id;
        res.lower_order_id = rhs_id;
    } else {
        res.higher_order_id = rhs_id;
        res.lower_order_id = lhs_id;
    }
    return res;
}

PriorityDisposition PriceTimePriorityPolicy::evaluate_modification(
    ModificationEventType event) const noexcept {
    switch (event) {
        case ModificationEventType::NewOrder:
        case ModificationEventType::CancelAndReplace:
            return PriorityDisposition::AssignNew;
        case ModificationEventType::PartialFill:
            return config_.modification_rules.retain_priority_on_partial_fill
                ? PriorityDisposition::Preserve
                : PriorityDisposition::Reset;
        case ModificationEventType::QuantityDecrease:
            return config_.modification_rules.retain_priority_on_qty_reduction
                ? PriorityDisposition::Preserve
                : PriorityDisposition::Reset;
        case ModificationEventType::QuantityIncrease:
            return config_.modification_rules.reset_priority_on_qty_increase
                ? PriorityDisposition::Reset
                : PriorityDisposition::Preserve;
        case ModificationEventType::PriceModification:
            return config_.modification_rules.reset_priority_on_price_change
                ? PriorityDisposition::Reset
                : PriorityDisposition::Preserve;
        case ModificationEventType::FullFill:
            return PriorityDisposition::Remove;
        case ModificationEventType::Rejected:
            return PriorityDisposition::None;
    }
    return PriorityDisposition::None;
}

PolicyCreationResult PriorityPolicyFactory::create(const PriorityPolicyConfig& config) {
    if (config.method != PriorityMethod::PriceTime) {
        return {false, nullptr,
                "Unsupported priority method; only PriceTime is implemented in M04.03"};
    }
    return {true, std::make_unique<PriceTimePriorityPolicy>(config), {}};
}

} // namespace lob::matching_engine::price_time_priority
