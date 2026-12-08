#include "order_book/queues/order_queue_manager.hpp"

namespace lob::order_book::queues {

OrderQueueManager::OrderQueueManager(
    levels::PriceLevelManager& level_manager,
    VenuePriorityPolicy policy) noexcept
    : level_manager_(level_manager), policy_(policy) {}

std::shared_ptr<OrderQueue> OrderQueueManager::find_queue(
    sides::BookSide side,
    core::PriceTick price) const noexcept {
    const auto* level = (side == sides::BookSide::Bid)
        ? level_manager_.bids().find_level(price)
        : level_manager_.asks().find_level(price);
    if (!level || !level->queue) {
        return nullptr;
    }
    return std::static_pointer_cast<OrderQueue>(level->queue);
}

OrderQueueOpResult OrderQueueManager::insert_order(const RestingOrder& order) {
    if (order.order_id == 0) {
        return {OrderQueueError::InvalidHandle, {}, "Order ID must be non-zero"};
    }
    if (order.remaining_quantity == 0) {
        return {OrderQueueError::InvalidQuantity, {}, "Remaining quantity must be positive"};
    }
    if (index_.contains(order.order_id)) {
        return {OrderQueueError::DuplicateOrderId, {}, "Order ID is already active"};
    }

    bool created_level = false;
    auto queue = find_queue(order.side, order.price);
    if (!queue) {
        queue = std::make_shared<OrderQueue>(order.side, order.price);
        const auto create_res = level_manager_.create_level(order.side, order.price, queue);
        if (!create_res.ok()) {
            return {OrderQueueError::InvalidPriceLevel, {}, create_res.message};
        }
        created_level = true;
    }

    const auto push_err = queue->push_back(order);
    if (push_err != OrderQueueError::None) {
        if (created_level) {
            level_manager_.delete_level(order.side, order.price);
        }
        return {push_err, {}, "Failed to push order to queue"};
    }

    const auto agg_res = level_manager_.add_order_contribution(
        order.side, order.price, order.remaining_quantity);
    if (!agg_res.ok()) {
        queue->remove(order.order_id);
        if (created_level) {
            level_manager_.delete_level(order.side, order.price);
        }
        return {OrderQueueError::AggregateMismatch, {}, agg_res.message};
    }

    auto handle = index_.register_order(order.order_id, order.side, order.price, queue);
    if (!handle.has_value()) {
        level_manager_.remove_order_contribution(
            order.side, order.price, order.remaining_quantity, created_level);
        queue->remove(order.order_id);
        return {OrderQueueError::IndexMismatch, {}, "Failed to register order handle"};
    }

    return {OrderQueueError::None, *handle, {}};
}

OrderQueueOpResult OrderQueueManager::remove_order(OrderHandle handle) {
    IndexedOrderLocation loc;
    const auto resolve_err = index_.resolve(handle, loc);
    if (resolve_err != OrderQueueError::None) {
        return {resolve_err, {}, "Invalid or stale order handle"};
    }

    auto removed_qty = loc.queue->remove(handle.order_id);
    if (!removed_qty.has_value()) {
        return {OrderQueueError::IndexMismatch, {}, "Order missing from its indexed queue"};
    }

    index_.unregister_order(handle);
    const auto agg_res = level_manager_.remove_order_contribution(
        loc.side, loc.price, *removed_qty, true);
    if (!agg_res.ok()) {
        return {OrderQueueError::AggregateMismatch, {}, agg_res.message};
    }

    return {OrderQueueError::None, handle, {}};
}

OrderQueueOpResult OrderQueueManager::apply_fill(
    OrderHandle handle,
    core::Quantity filled_quantity) {
    if (filled_quantity == 0) {
        return {OrderQueueError::InvalidQuantity, {}, "Fill quantity must be positive"};
    }

    IndexedOrderLocation loc;
    const auto resolve_err = index_.resolve(handle, loc);
    if (resolve_err != OrderQueueError::None) {
        return {resolve_err, {}, "Invalid or stale order handle"};
    }

    auto view = loc.queue->find(handle.order_id);
    if (!view.has_value()) {
        return {OrderQueueError::IndexMismatch, {}, "Order missing from queue"};
    }
    if (filled_quantity > view->remaining_quantity) {
        return {OrderQueueError::InvalidQuantity, {}, "Fill exceeds remaining quantity"};
    }

    if (filled_quantity == view->remaining_quantity) {
        return remove_order(handle);
    }

    const auto red_err = loc.queue->reduce_quantity(handle.order_id, filled_quantity);
    if (red_err != OrderQueueError::None) {
        return {red_err, {}, "Failed to reduce order quantity"};
    }

    const auto agg_res = level_manager_.apply_partial_fill(loc.side, loc.price, filled_quantity);
    if (!agg_res.ok()) {
        return {OrderQueueError::AggregateMismatch, {}, agg_res.message};
    }

    return {OrderQueueError::None, handle, {}};
}

std::optional<OrderView> OrderQueueManager::find_order(OrderHandle handle) const {
    IndexedOrderLocation loc;
    if (index_.resolve(handle, loc) != OrderQueueError::None) {
        return std::nullopt;
    }
    return loc.queue->find(handle.order_id);
}

std::optional<std::size_t> OrderQueueManager::queue_position(OrderHandle handle) const {
    IndexedOrderLocation loc;
    if (index_.resolve(handle, loc) != OrderQueueError::None) {
        return std::nullopt;
    }
    return loc.queue->queue_position(handle.order_id);
}

std::optional<OrderView> OrderQueueManager::level_head(
    sides::BookSide side,
    core::PriceTick price) const noexcept {
    auto q = find_queue(side, price);
    return q ? q->head() : std::nullopt;
}

std::optional<OrderView> OrderQueueManager::level_tail(
    sides::BookSide side,
    core::PriceTick price) const noexcept {
    auto q = find_queue(side, price);
    return q ? q->tail() : std::nullopt;
}

std::shared_ptr<const OrderQueue> OrderQueueManager::get_queue(
    sides::BookSide side,
    core::PriceTick price) const noexcept {
    return find_queue(side, price);
}

} // namespace lob::order_book::queues
