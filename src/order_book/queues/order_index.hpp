#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <unordered_map>

#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/queues/order_handle.hpp"
#include "order_book/queues/order_queue.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::order_book::queues {

struct IndexedOrderLocation {
    OrderHandle handle{};
    sides::BookSide side{sides::BookSide::Bid};
    core::PriceTick price{0};
    std::shared_ptr<OrderQueue> queue;
};

/// Global active-order index with generation-based stale-handle protection.
/// Guarantees an order ID can belong to at most one active queue at a time.
class OrderIndex {
public:
    /// Registers an active order and returns a fresh generation-tagged OrderHandle.
    /// Returns std::nullopt if order_id is already active.
    std::optional<OrderHandle> register_order(
        core::OrderId order_id,
        sides::BookSide side,
        core::PriceTick price,
        std::shared_ptr<OrderQueue> queue);

    /// Validates handle + generation and returns its active location if valid.
    OrderQueueError resolve(OrderHandle handle, IndexedOrderLocation& out) const;

    /// Checks whether an order_id is currently active.
    bool contains(core::OrderId order_id) const noexcept;
    std::optional<OrderHandle> handle_for(core::OrderId order_id) const noexcept {
        auto it = active_.find(order_id);
        return it == active_.end() ? std::nullopt : std::optional<OrderHandle>{it->second.handle};
    }

    /// Removes and invalidates an active handle.
    OrderQueueError unregister_order(OrderHandle handle);

    std::size_t active_count() const noexcept { return active_.size(); }
    const std::unordered_map<core::OrderId, IndexedOrderLocation>& entries() const noexcept {
        return active_;
    }
    void clear() noexcept { active_.clear(); }
    void swap(OrderIndex& other) noexcept {
        std::swap(next_generation_, other.next_generation_);
        active_.swap(other.active_);
        last_generation_.swap(other.last_generation_);
    }

private:
    std::uint32_t next_generation_{1};
    std::unordered_map<core::OrderId, IndexedOrderLocation> active_;
    std::unordered_map<core::OrderId, std::uint32_t> last_generation_;
};

} // namespace lob::order_book::queues
