#include "order_book/queues/order_index.hpp"

namespace lob::order_book::queues {

std::optional<OrderHandle> OrderIndex::register_order(
    core::OrderId order_id,
    sides::BookSide side,
    core::PriceTick price,
    std::shared_ptr<OrderQueue> queue) {
    if (order_id == 0 || !queue) {
        return std::nullopt;
    }
    if (active_.find(order_id) != active_.end()) {
        return std::nullopt;
    }

    const std::uint32_t gen = next_generation_++;
    if (next_generation_ == 0) {
        next_generation_ = 1;
    }

    OrderHandle handle{order_id, gen};
    active_.emplace(order_id, IndexedOrderLocation{handle, side, price, std::move(queue)});
    last_generation_[order_id] = gen;
    return handle;
}

OrderQueueError OrderIndex::resolve(OrderHandle handle, IndexedOrderLocation& out) const {
    if (!handle.valid()) {
        return OrderQueueError::InvalidHandle;
    }
    auto it = active_.find(handle.order_id);
    if (it == active_.end()) {
        auto hist = last_generation_.find(handle.order_id);
        if (hist != last_generation_.end()) {
            return OrderQueueError::StaleHandle;
        }
        return OrderQueueError::OrderNotFound;
    }
    if (it->second.handle.generation != handle.generation) {
        return OrderQueueError::StaleHandle;
    }
    out = it->second;
    return OrderQueueError::None;
}

bool OrderIndex::contains(core::OrderId order_id) const noexcept {
    return active_.find(order_id) != active_.end();
}

OrderQueueError OrderIndex::unregister_order(OrderHandle handle) {
    IndexedOrderLocation loc;
    const auto err = resolve(handle, loc);
    if (err != OrderQueueError::None) {
        return err;
    }
    active_.erase(handle.order_id);
    return OrderQueueError::None;
}

} // namespace lob::order_book::queues
