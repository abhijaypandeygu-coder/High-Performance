#include "order_book/sides/bid_side.hpp"

namespace lob::order_book::sides {

SideOperationStatus BidSide::insert_level(core::PriceTick price) {
    auto [it, inserted] = levels_.emplace(price, PriceLevel{price});
    (void)it;
    return inserted ? SideOperationStatus::Success : SideOperationStatus::DuplicateLevel;
}

SideOperationStatus BidSide::remove_level(core::PriceTick price) {
    auto erased = levels_.erase(price);
    return erased > 0 ? SideOperationStatus::Success : SideOperationStatus::LevelNotFound;
}

bool BidSide::contains(core::PriceTick price) const noexcept {
    return levels_.find(price) != levels_.end();
}

const PriceLevel* BidSide::find_level(core::PriceTick price) const noexcept {
    auto it = levels_.find(price);
    if (it == levels_.end()) {
        return nullptr;
    }
    return &it->second;
}

std::optional<core::PriceTick> BidSide::best_bid() const noexcept {
    if (levels_.empty()) {
        return std::nullopt;
    }
    return levels_.begin()->first;
}

bool BidSide::empty() const noexcept {
    return levels_.empty();
}

std::size_t BidSide::level_count() const noexcept {
    return levels_.size();
}

void BidSide::clear() noexcept {
    levels_.clear();
}

BidSide::const_iterator BidSide::begin() const noexcept {
    return levels_.begin();
}

BidSide::const_iterator BidSide::end() const noexcept {
    return levels_.end();
}

BidSide::const_iterator BidSide::cbegin() const noexcept {
    return levels_.cbegin();
}

BidSide::const_iterator BidSide::cend() const noexcept {
    return levels_.cend();
}

} // namespace lob::order_book::sides
