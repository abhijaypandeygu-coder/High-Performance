#pragma once

#include <cstddef>
#include <list>
#include <optional>
#include <unordered_map>

#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/queues/order_handle.hpp"
#include "order_book/queues/order_node.hpp"
#include "order_book/queues/order_queue_interface.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::order_book::queues {

/// Per-price-level FIFO order queue implementing M03.02's IOrderQueue contract.
/// Uses std::list for O(1) tail insertion, O(1) arbitrary removal via iterator index,
/// O(1) head/tail/size access, and deterministic FIFO traversal.
class OrderQueue final : public IOrderQueue {
public:
    using ListType = std::list<RestingOrder>;
    using const_iterator = ListType::const_iterator;

    OrderQueue(sides::BookSide side, core::PriceTick price) noexcept;

    sides::BookSide side() const noexcept { return side_; }
    core::PriceTick price() const noexcept { return price_; }

    // IOrderQueue overrides
    bool empty() const noexcept override { return orders_.empty(); }
    std::size_t size() const noexcept override { return orders_.size(); }
    core::Quantity recompute_aggregate_quantity() const noexcept override;
    bool contains(core::OrderId order_id) const noexcept override;

    /// Appends a resting order to the queue tail.
    OrderQueueError push_back(const RestingOrder& order);

    /// Removes an order by ID in O(1) average time.
    /// Returns the removed order's remaining_quantity if successful.
    std::optional<core::Quantity> remove(core::OrderId order_id);

    /// Reduces remaining_quantity of an order in place (preserves FIFO position).
    OrderQueueError reduce_quantity(core::OrderId order_id, core::Quantity delta);

    /// Controlled read-only head and tail access.
    std::optional<OrderView> head() const noexcept;
    std::optional<OrderView> tail() const noexcept;
    std::optional<OrderView> find(core::OrderId order_id) const noexcept;

    /// 1-based FIFO queue position (head == 1). O(N) traversal on demand.
    std::optional<std::size_t> queue_position(core::OrderId order_id) const noexcept;

    /// Read-only FIFO traversal from head to tail.
    const_iterator begin() const noexcept { return orders_.cbegin(); }
    const_iterator end() const noexcept { return orders_.cend(); }
    const_iterator cbegin() const noexcept { return orders_.cbegin(); }
    const_iterator cend() const noexcept { return orders_.cend(); }

private:
    sides::BookSide side_;
    core::PriceTick price_;
    ListType orders_;
    std::unordered_map<core::OrderId, ListType::iterator> index_;
};

} // namespace lob::order_book::queues
