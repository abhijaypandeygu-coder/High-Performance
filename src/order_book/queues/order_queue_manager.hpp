#pragma once

#include <cstddef>
#include <memory>
#include <optional>

#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/levels/price_level_manager.hpp"
#include "order_book/queues/order_handle.hpp"
#include "order_book/queues/order_index.hpp"
#include "order_book/queues/order_node.hpp"
#include "order_book/queues/order_queue.hpp"
#include "order_book/queues/priority_key.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::order_book::queues {

/// Transactional coordinator connecting M03.02 PriceLevelManager, per-level OrderQueue,
/// and global generation-protected OrderIndex.
class OrderQueueManager {
public:
    explicit OrderQueueManager(
        levels::PriceLevelManager& level_manager,
        VenuePriorityPolicy policy = {}) noexcept;

    /// Inserts a new resting order at its price level's FIFO tail.
    /// Creates the price level and queue if absent, and commits M03.02 aggregates.
    OrderQueueOpResult insert_order(const RestingOrder& order);

    /// Removes an active order by generation-protected handle.
    /// Updates M03.02 aggregates and cleans up empty price levels automatically.
    OrderQueueOpResult remove_order(OrderHandle handle);

    /// Applies a partial fill (or full fill if filled_quantity == remaining_quantity).
    /// Partial fills preserve FIFO queue position and order count when policy allows.
    OrderQueueOpResult apply_fill(OrderHandle handle, core::Quantity filled_quantity);

    /// Read-only queries.
    std::optional<OrderView> find_order(OrderHandle handle) const;
    std::optional<std::size_t> queue_position(OrderHandle handle) const;
    std::optional<OrderView> level_head(sides::BookSide side, core::PriceTick price) const noexcept;
    std::optional<OrderView> level_tail(sides::BookSide side, core::PriceTick price) const noexcept;
    std::shared_ptr<const OrderQueue> get_queue(sides::BookSide side, core::PriceTick price) const noexcept;

    std::size_t active_order_count() const noexcept { return index_.active_count(); }
    const VenuePriorityPolicy& policy() const noexcept { return policy_; }
    const OrderIndex& index() const noexcept { return index_; }
    std::optional<OrderHandle> handle_for(core::OrderId order_id) const noexcept {
        return index_.handle_for(order_id);
    }
    void swap_index(OrderQueueManager& other) noexcept { index_.swap(other.index_); }

private:
    std::shared_ptr<OrderQueue> find_queue(sides::BookSide side, core::PriceTick price) const noexcept;

    levels::PriceLevelManager& level_manager_;
    VenuePriorityPolicy policy_;
    OrderIndex index_;
};

} // namespace lob::order_book::queues
