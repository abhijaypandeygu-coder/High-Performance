#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::order_book::levels {

enum class PriceLevelState : std::uint8_t {
    Active = 0,
    PendingRemoval = 1,
    Deleted = 2,
    Invalid = 3
};

enum class PriceLevelError : std::uint8_t {
    None = 0,
    LevelAlreadyExists = 1,
    LevelNotFound = 2,
    InvalidPrice = 3,
    InvalidSide = 4,
    QuantityOverflow = 5,
    QuantityUnderflow = 6,
    OrderCountOverflow = 7,
    OrderCountUnderflow = 8,
    LevelNotEmpty = 9,
    QueueMismatch = 10,
    AggregateMismatch = 11,
    StaleHandle = 12,
    InternalInvariantViolation = 13
};

struct PriceLevelOpResult {
    PriceLevelError error{PriceLevelError::None};
    std::string message;

    constexpr bool ok() const noexcept { return error == PriceLevelError::None; }
};

struct ValidationIssue {
    PriceLevelError error{PriceLevelError::None};
    std::string description;
};

struct PriceLevelValidationResult {
    bool valid{true};
    core::PriceTick price{0};
    sides::BookSide side{sides::BookSide::Bid};
    core::Quantity stored_quantity{0};
    core::Quantity recomputed_quantity{0};
    core::OrderCount stored_order_count{0};
    core::OrderCount recomputed_order_count{0};
    std::vector<ValidationIssue> issues;
};

struct PriceLevelView {
    core::PriceTick price{0};
    sides::BookSide side{sides::BookSide::Bid};
    core::Quantity aggregate_quantity{0};
    core::OrderCount order_count{0};
    PriceLevelState state{PriceLevelState::Active};
};

constexpr const char* to_string(PriceLevelError err) noexcept {
    switch (err) {
        case PriceLevelError::None: return "None";
        case PriceLevelError::LevelAlreadyExists: return "LevelAlreadyExists";
        case PriceLevelError::LevelNotFound: return "LevelNotFound";
        case PriceLevelError::InvalidPrice: return "InvalidPrice";
        case PriceLevelError::InvalidSide: return "InvalidSide";
        case PriceLevelError::QuantityOverflow: return "QuantityOverflow";
        case PriceLevelError::QuantityUnderflow: return "QuantityUnderflow";
        case PriceLevelError::OrderCountOverflow: return "OrderCountOverflow";
        case PriceLevelError::OrderCountUnderflow: return "OrderCountUnderflow";
        case PriceLevelError::LevelNotEmpty: return "LevelNotEmpty";
        case PriceLevelError::QueueMismatch: return "QueueMismatch";
        case PriceLevelError::AggregateMismatch: return "AggregateMismatch";
        case PriceLevelError::StaleHandle: return "StaleHandle";
        case PriceLevelError::InternalInvariantViolation: return "InternalInvariantViolation";
    }
    return "Unknown";
}

} // namespace lob::order_book::levels
