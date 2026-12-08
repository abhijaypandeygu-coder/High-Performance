#pragma once

#include <memory>
#include <string>

#include "matching_engine/price_time_priority/priority_types.hpp"
#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/queues/priority_key.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::matching_engine::price_time_priority {

class IOrderPriorityPolicy {
public:
    virtual ~IOrderPriorityPolicy() = default;

    virtual const std::string& policy_id() const noexcept = 0;
    virtual std::uint32_t policy_version() const noexcept = 0;
    virtual PriorityMethod method() const noexcept = 0;

    /// Returns true if lhs has strictly higher price priority than rhs on the given side.
    virtual bool is_better_price(
        order_book::sides::BookSide side,
        order_book::core::PriceTick lhs,
        order_book::core::PriceTick rhs) const noexcept = 0;

    /// Compares two orders at the same price level.
    virtual PriorityComparisonResult compare_same_price(
        order_book::core::OrderId lhs_id,
        order_book::queues::PriorityKey lhs_key,
        order_book::core::OrderId rhs_id,
        order_book::queues::PriorityKey rhs_key) const = 0;

    virtual PriorityDisposition evaluate_modification(
        ModificationEventType event) const noexcept = 0;
};

class PriceTimePriorityPolicy final : public IOrderPriorityPolicy {
public:
    explicit PriceTimePriorityPolicy(PriorityPolicyConfig config = {});

    const std::string& policy_id() const noexcept override { return config_.policy_id; }
    std::uint32_t policy_version() const noexcept override { return config_.policy_version; }
    PriorityMethod method() const noexcept override { return PriorityMethod::PriceTime; }

    bool is_better_price(
        order_book::sides::BookSide side,
        order_book::core::PriceTick lhs,
        order_book::core::PriceTick rhs) const noexcept override;

    PriorityComparisonResult compare_same_price(
        order_book::core::OrderId lhs_id,
        order_book::queues::PriorityKey lhs_key,
        order_book::core::OrderId rhs_id,
        order_book::queues::PriorityKey rhs_key) const override;

    PriorityDisposition evaluate_modification(
        ModificationEventType event) const noexcept override;

    const PriorityPolicyConfig& config() const noexcept { return config_; }

private:
    PriorityPolicyConfig config_;
};

struct PolicyCreationResult {
    bool ok{true};
    std::unique_ptr<IOrderPriorityPolicy> policy;
    std::string error_message;
};

class PriorityPolicyFactory {
public:
    static PolicyCreationResult create(const PriorityPolicyConfig& config);
};

} // namespace lob::matching_engine::price_time_priority
