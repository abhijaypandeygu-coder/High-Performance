#include "order_book/queues/order_queue.hpp"

namespace lob::order_book::queues {

OrderQueue::OrderQueue(sides::BookSide side, core::PriceTick price) noexcept
    : side_(side), price_(price) {}

core::Quantity OrderQueue::recompute_aggregate_quantity() const noexcept {
    core::Quantity total = 0;
    for (const auto& order : orders_) {
        total += order.remaining_quantity;
    }
    return total;
}

bool OrderQueue::contains(core::OrderId order_id) const noexcept {
    return index_.find(order_id) != index_.end();
}

OrderQueueError OrderQueue::push_back(const RestingOrder& order) {
    if (order.order_id == 0) {
        return OrderQueueError::InvalidHandle;
    }
    if (order.side != side_) {
        return OrderQueueError::InvalidSide;
    }
    if (order.price != price_) {
        return OrderQueueError::InvalidPriceLevel;
    }
    if (order.remaining_quantity == 0) {
        return OrderQueueError::InvalidQuantity;
    }
    if (index_.find(order.order_id) != index_.end()) {
        return OrderQueueError::DuplicateOrderId;
    }

    orders_.push_back(order);
    auto it = std::prev(orders_.end());
    index_.emplace(order.order_id, it);
    return OrderQueueError::None;
}

std::optional<core::Quantity> OrderQueue::remove(core::OrderId order_id) {
    auto it = index_.find(order_id);
    if (it == index_.end()) {
        return std::nullopt;
    }
    const core::Quantity rem = it->second->remaining_quantity;
    orders_.erase(it->second);
    index_.erase(it);
    return rem;
}

OrderQueueError OrderQueue::reduce_quantity(core::OrderId order_id, core::Quantity delta) {
    auto it = index_.find(order_id);
    if (it == index_.end()) {
        return OrderQueueError::OrderNotFound;
    }
    if (delta == 0 || delta > it->second->remaining_quantity) {
        return OrderQueueError::InvalidQuantity;
    }
    it->second->remaining_quantity -= delta;
    return OrderQueueError::None;
}

std::optional<OrderView> OrderQueue::head() const noexcept {
    if (orders_.empty()) {
        return std::nullopt;
    }
    return make_order_view(orders_.front());
}

std::optional<OrderView> OrderQueue::tail() const noexcept {
    if (orders_.empty()) {
        return std::nullopt;
    }
    return make_order_view(orders_.back());
}

std::optional<OrderView> OrderQueue::find(core::OrderId order_id) const noexcept {
    auto it = index_.find(order_id);
    if (it == index_.end()) {
        return std::nullopt;
    }
    return make_order_view(*it->second);
}

std::optional<std::size_t> OrderQueue::queue_position(core::OrderId order_id) const noexcept {
    if (index_.find(order_id) == index_.end()) {
        return std::nullopt;
    }
    std::size_t pos = 1;
    for (const auto& order : orders_) {
        if (order.order_id == order_id) {
            return pos;
        }
        ++pos;
    }
    return std::nullopt;
}

} // namespace lob::order_book::queues
