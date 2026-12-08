#pragma once

#include <cstddef>

#include "order_book/core/quantity.hpp"

namespace lob::order_book::queues {

/// Minimal M03.03 Order Queue integration contract.
/// M03.02 uses this interface to verify queue emptiness, order count,
/// and recomputed aggregate quantity during validation and cleanup.
class IOrderQueue {
public:
    virtual ~IOrderQueue() = default;

    virtual bool empty() const noexcept = 0;
    virtual std::size_t size() const noexcept = 0;
    virtual core::Quantity recompute_aggregate_quantity() const noexcept = 0;
    virtual bool contains(core::OrderId order_id) const noexcept = 0;
};

} // namespace lob::order_book::queues
