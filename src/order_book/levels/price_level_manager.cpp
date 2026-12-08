#include "order_book/levels/price_level_manager.hpp"

#include <limits>

#include "order_book/levels/price_level_validation.hpp"

namespace lob::order_book::levels {

PriceLevelManager::PriceLevelManager(sides::BidSide& bids, sides::AskSide& asks) noexcept
    : bids_(bids), asks_(asks) {}

sides::PriceLevel* PriceLevelManager::find_mutable(
    sides::BookSide side,
    core::PriceTick price) noexcept {
    if (side == sides::BookSide::Bid) {
        auto it = bids_.levels_.find(price);
        return it == bids_.levels_.end() ? nullptr : &it->second;
    }
    auto it = asks_.levels_.find(price);
    return it == asks_.levels_.end() ? nullptr : &it->second;
}

const sides::PriceLevel* PriceLevelManager::find_const(
    sides::BookSide side,
    core::PriceTick price) const noexcept {
    return side == sides::BookSide::Bid ? bids_.find_level(price) : asks_.find_level(price);
}

PriceLevelOpResult PriceLevelManager::create_level(
    sides::BookSide side,
    core::PriceTick price,
    std::shared_ptr<queues::IOrderQueue> queue) {
    sides::PriceLevel level;
    level.price = price;
    level.side = side;
    level.aggregate_quantity = 0;
    level.order_count = 0;
    level.state = PriceLevelState::Active;
    level.queue = std::move(queue);

    if (side == sides::BookSide::Bid) {
        auto [it, inserted] = bids_.levels_.emplace(price, std::move(level));
        (void)it;
        if (!inserted) {
            return {PriceLevelError::LevelAlreadyExists, "Bid price level already exists"};
        }
        return {PriceLevelError::None, {}};
    }

    auto [it, inserted] = asks_.levels_.emplace(price, std::move(level));
    (void)it;
    if (!inserted) {
        return {PriceLevelError::LevelAlreadyExists, "Ask price level already exists"};
    }
    return {PriceLevelError::None, {}};
}

PriceLevelOpResult PriceLevelManager::delete_level(
    sides::BookSide side,
    core::PriceTick price) {
    const auto* level = find_const(side, price);
    if (!level) {
        return {PriceLevelError::LevelNotFound, "Price level not found"};
    }
    if (level->aggregate_quantity != 0 || level->order_count != 0) {
        return {PriceLevelError::LevelNotEmpty, "Cannot delete non-empty price level"};
    }
    if (level->queue && !level->queue->empty()) {
        return {PriceLevelError::QueueMismatch, "Cannot delete price level with non-empty queue"};
    }

    if (side == sides::BookSide::Bid) {
        bids_.levels_.erase(price);
    } else {
        asks_.levels_.erase(price);
    }
    return {PriceLevelError::None, {}};
}

PriceLevelOpResult PriceLevelManager::force_delete_level(
    sides::BookSide side,
    core::PriceTick price) {
    const std::size_t erased = (side == sides::BookSide::Bid)
        ? bids_.levels_.erase(price)
        : asks_.levels_.erase(price);
    if (erased == 0) {
        return {PriceLevelError::LevelNotFound, "Price level not found"};
    }
    return {PriceLevelError::None, {}};
}

PriceLevelOpResult PriceLevelManager::add_order_contribution(
    sides::BookSide side,
    core::PriceTick price,
    core::Quantity quantity) {
    auto* level = find_mutable(side, price);
    if (!level) {
        return {PriceLevelError::LevelNotFound, "Price level not found"};
    }
    if (level->aggregate_quantity > std::numeric_limits<core::Quantity>::max() - quantity) {
        return {PriceLevelError::QuantityOverflow, "Aggregate quantity overflow"};
    }
    if (level->order_count == std::numeric_limits<core::OrderCount>::max()) {
        return {PriceLevelError::OrderCountOverflow, "Order count overflow"};
    }

    level->aggregate_quantity += quantity;
    level->order_count += 1;
    return {PriceLevelError::None, {}};
}

PriceLevelOpResult PriceLevelManager::apply_partial_fill(
    sides::BookSide side,
    core::PriceTick price,
    core::Quantity filled_quantity) {
    auto* level = find_mutable(side, price);
    if (!level) {
        return {PriceLevelError::LevelNotFound, "Price level not found"};
    }
    if (filled_quantity > level->aggregate_quantity) {
        return {PriceLevelError::QuantityUnderflow, "Partial fill exceeds aggregate quantity"};
    }

    level->aggregate_quantity -= filled_quantity;
    return {PriceLevelError::None, {}};
}

PriceLevelOpResult PriceLevelManager::remove_order_contribution(
    sides::BookSide side,
    core::PriceTick price,
    core::Quantity remaining_quantity,
    bool auto_cleanup) {
    auto* level = find_mutable(side, price);
    if (!level) {
        return {PriceLevelError::LevelNotFound, "Price level not found"};
    }
    if (remaining_quantity > level->aggregate_quantity) {
        return {PriceLevelError::QuantityUnderflow, "Removed quantity exceeds aggregate quantity"};
    }
    if (level->order_count == 0) {
        return {PriceLevelError::OrderCountUnderflow, "Order count underflow"};
    }

    level->aggregate_quantity -= remaining_quantity;
    level->order_count -= 1;

    if (auto_cleanup && level->aggregate_quantity == 0 && level->order_count == 0) {
        if (!level->queue || level->queue->empty()) {
            if (side == sides::BookSide::Bid) {
                bids_.levels_.erase(price);
            } else {
                asks_.levels_.erase(price);
            }
        }
    }
    return {PriceLevelError::None, {}};
}

PriceLevelOpResult PriceLevelManager::cleanup_if_empty(
    sides::BookSide side,
    core::PriceTick price) {
    const auto* level = find_const(side, price);
    if (!level) {
        return {PriceLevelError::LevelNotFound, "Price level not found"};
    }
    if (level->aggregate_quantity == 0 && level->order_count == 0) {
        if (level->queue && !level->queue->empty()) {
            return {PriceLevelError::QueueMismatch, "Zero quantity/count but queue is non-empty"};
        }
        return delete_level(side, price);
    }
    return {PriceLevelError::LevelNotEmpty, "Level is not empty"};
}

std::optional<PriceLevelView> PriceLevelManager::find_level(
    sides::BookSide side,
    core::PriceTick price) const noexcept {
    const auto* level = find_const(side, price);
    if (!level) {
        return std::nullopt;
    }
    return PriceLevelView{
        level->price,
        level->side,
        level->aggregate_quantity,
        level->order_count,
        level->state
    };
}

PriceLevelValidationResult PriceLevelManager::validate_level(
    sides::BookSide side,
    core::PriceTick price) const {
    const auto* level = find_const(side, price);
    if (!level) {
        PriceLevelValidationResult res;
        res.valid = false;
        res.price = price;
        res.side = side;
        res.issues.push_back({PriceLevelError::LevelNotFound, "Price level not found"});
        return res;
    }
    return PriceLevelValidator::validate(*level, side, price);
}

} // namespace lob::order_book::levels
