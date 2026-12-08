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

/// Independent ask-side price-level container.
/// Maintains ascending price priority (lowest ask price is best).
class AskSide {
    friend class ::lob::order_book::levels::PriceLevelManager;
public:
    using Container = std::map<core::PriceTick, PriceLevel, std::less<core::PriceTick>>;
    using const_iterator = Container::const_iterator;

    static constexpr BookSide side() noexcept { return BookSide::Ask; }

    /// Inserts a new ask price level.
    /// Returns SideOperationStatus::DuplicateLevel if the price already exists.
    SideOperationStatus insert_level(core::PriceTick price);

    /// Removes an existing ask price level.
    /// Returns SideOperationStatus::LevelNotFound if the price does not exist.
    SideOperationStatus remove_level(core::PriceTick price);

    /// Checks whether an ask price level exists.
    bool contains(core::PriceTick price) const noexcept;

    /// Returns a read-only pointer to the price level if present, else nullptr.
    const PriceLevel* find_level(core::PriceTick price) const noexcept;

    /// Returns the lowest active ask price, or std::nullopt if empty.
    /// O(1) via begin() on the ascending ordered map.
    std::optional<core::PriceTick> best_ask() const noexcept;

    bool empty() const noexcept;
    std::size_t level_count() const noexcept;
    void clear() noexcept;
    void swap(AskSide& other) noexcept { levels_.swap(other.levels_); }

    /// Controlled read-only traversal in ascending price priority.
    const_iterator begin() const noexcept;
    const_iterator end() const noexcept;
    const_iterator cbegin() const noexcept;
    const_iterator cend() const noexcept;

private:
    Container levels_;
};

} // namespace lob::order_book::sides
