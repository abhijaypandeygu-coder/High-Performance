#pragma once

#include <cstddef>
#include <functional>
#include <map>
#include <optional>

#include "order_book/core/price_tick.hpp"
#include "order_book/sides/price_level.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::order_book::levels {
class PriceLevelManager;
}

namespace lob::order_book::sides {

/// Independent bid-side price-level container.
/// Maintains descending price priority (highest bid price is best).
class BidSide {
    friend class ::lob::order_book::levels::PriceLevelManager;
public:
    using Container = std::map<core::PriceTick, PriceLevel, std::greater<core::PriceTick>>;
    using const_iterator = Container::const_iterator;

    static constexpr BookSide side() noexcept { return BookSide::Bid; }

    /// Inserts a new bid price level.
    /// Returns SideOperationStatus::DuplicateLevel if the price already exists.
    SideOperationStatus insert_level(core::PriceTick price);

    /// Removes an existing bid price level.
    /// Returns SideOperationStatus::LevelNotFound if the price does not exist.
    SideOperationStatus remove_level(core::PriceTick price);

    /// Checks whether a bid price level exists.
    bool contains(core::PriceTick price) const noexcept;

    /// Returns a read-only pointer to the price level if present, else nullptr.
    const PriceLevel* find_level(core::PriceTick price) const noexcept;

    /// Returns the highest active bid price, or std::nullopt if empty.
    /// O(1) via begin() on the descending ordered map.
    std::optional<core::PriceTick> best_bid() const noexcept;

    bool empty() const noexcept;
    std::size_t level_count() const noexcept;
    void clear() noexcept;
    void swap(BidSide& other) noexcept { levels_.swap(other.levels_); }

    /// Controlled read-only traversal in descending price priority.
    const_iterator begin() const noexcept;
    const_iterator end() const noexcept;
    const_iterator cbegin() const noexcept;
    const_iterator cend() const noexcept;

private:
    Container levels_;
};

} // namespace lob::order_book::sides
