#pragma once

#include <memory>
#include <optional>

#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/levels/price_level_state.hpp"
#include "order_book/queues/order_queue_interface.hpp"
#include "order_book/sides/ask_side.hpp"
#include "order_book/sides/bid_side.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::order_book::levels {

/// Manages price-level lifecycle, checked aggregate quantity, active order count,
/// zero-quantity cleanup, and consistency validation on top of M03.01 BidSide/AskSide.
class PriceLevelManager {
public:
    PriceLevelManager(sides::BidSide& bids, sides::AskSide& asks) noexcept;

    /// Creates an empty price level on the specified side.
    PriceLevelOpResult create_level(
        sides::BookSide side,
        core::PriceTick price,
        std::shared_ptr<queues::IOrderQueue> queue = nullptr);

    /// Safely deletes a price level only if aggregate_quantity == 0, order_count == 0,
    /// and the attached queue (if any) is empty.
    PriceLevelOpResult delete_level(sides::BookSide side, core::PriceTick price);

    /// Administrative forced deletion for recovery/corrupted-state cleanup only.
    PriceLevelOpResult force_delete_level(sides::BookSide side, core::PriceTick price);

    /// Transactionally adds a new active order's displayed quantity and increments order_count.
    PriceLevelOpResult add_order_contribution(
        sides::BookSide side,
        core::PriceTick price,
        core::Quantity quantity);

    /// Decreases aggregate_quantity for a partial fill without changing order_count.
    PriceLevelOpResult apply_partial_fill(
        sides::BookSide side,
        core::PriceTick price,
        core::Quantity filled_quantity);

    /// Removes an order's remaining quantity and decrements order_count.
    /// If auto_cleanup is true and the level becomes empty (qty==0, count==0, queue empty),
    /// removes the level from its side index.
    PriceLevelOpResult remove_order_contribution(
        sides::BookSide side,
        core::PriceTick price,
        core::Quantity remaining_quantity,
        bool auto_cleanup = true);

    /// Checks zero-quantity cleanup invariant and deletes the level if valid & empty.
    PriceLevelOpResult cleanup_if_empty(sides::BookSide side, core::PriceTick price);

    /// Read-only view of a price level.
    std::optional<PriceLevelView> find_level(
        sides::BookSide side,
        core::PriceTick price) const noexcept;

    /// Full consistency validation for a single price level.
    PriceLevelValidationResult validate_level(
        sides::BookSide side,
        core::PriceTick price) const;

    const sides::BidSide& bids() const noexcept { return bids_; }
    const sides::AskSide& asks() const noexcept { return asks_; }

private:
    sides::PriceLevel* find_mutable(sides::BookSide side, core::PriceTick price) noexcept;
    const sides::PriceLevel* find_const(sides::BookSide side, core::PriceTick price) const noexcept;

    sides::BidSide& bids_;
    sides::AskSide& asks_;
};

} // namespace lob::order_book::levels
