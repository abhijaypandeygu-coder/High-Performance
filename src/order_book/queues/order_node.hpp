#pragma once

#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/queues/priority_key.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::order_book::queues {

/// Resting order data stored in a per-price-level FIFO queue.
struct RestingOrder {
    core::OrderId order_id{0};
    core::PriceTick price{0};
    core::Quantity original_quantity{0};
    core::Quantity remaining_quantity{0};
    sides::BookSide side{sides::BookSide::Bid};
    PriorityKey priority{};
};

/// Controlled read-only view of a resting order.
struct OrderView {
    core::OrderId order_id{0};
    core::PriceTick price{0};
    core::Quantity original_quantity{0};
    core::Quantity remaining_quantity{0};
    sides::BookSide side{sides::BookSide::Bid};
    PriorityKey priority{};
};

inline OrderView make_order_view(const RestingOrder& order) noexcept {
    return OrderView{
        order.order_id,
        order.price,
        order.original_quantity,
        order.remaining_quantity,
        order.side,
        order.priority
    };
}

} // namespace lob::order_book::queues
