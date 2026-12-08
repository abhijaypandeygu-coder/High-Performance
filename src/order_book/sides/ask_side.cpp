#include "order_book/sides/ask_side.hpp"

namespace lob::order_book::sides {

SideOperationStatus AskSide::insert_level(core::PriceTick price) {
    auto [it, inserted] = levels_.emplace(price, PriceLevel{price});
    (void)it;
    return inserted ? SideOperationStatus::Success : SideOperationStatus::DuplicateLevel;
}

SideOperationStatus AskSide::remove_level(core::PriceTick price) {
    auto erased = levels_.erase(price);
    return erased > 0 ? SideOperationStatus::Success : SideOperationStatus::LevelNotFound;
}

bool AskSide::contains(core::PriceTick price) const noexcept {
    return levels_.find(price) != levels_.end();
}

const PriceLevel* AskSide::find_level(core::PriceTick price) const noexcept {
    auto it = levels_.find(price);
    if (it == levels_.end()) {
        return nullptr;
    }
    return &it->second;
}

std::optional<core::PriceTick> AskSide::best_ask() const noexcept {
    if (levels_.empty()) {
        return std::nullopt;
    }
    return levels_.begin()->first;
}

bool AskSide::empty() const noexcept {
    return levels_.empty();
}

std::size_t AskSide::level_count() const noexcept {
    return levels_.size();
}

void AskSide::clear() noexcept {
    levels_.clear();
}

AskSide::const_iterator AskSide::begin() const noexcept {
    return levels_.begin();
}

AskSide::const_iterator AskSide::end() const noexcept {
    return levels_.end();
}

AskSide::const_iterator AskSide::cbegin() const noexcept {
    return levels_.cbegin();
}

AskSide::const_iterator AskSide::cend() const noexcept {
    return levels_.cend();
}

} // namespace lob::order_book::sides
