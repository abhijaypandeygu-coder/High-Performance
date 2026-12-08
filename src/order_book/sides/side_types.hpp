#pragma once

#include <cstdint>

namespace lob::order_book::sides {

/// Explicit book side representation with distinct price-priority rules:
/// - Bid: descending price priority (highest price is best)
/// - Ask: ascending price priority (lowest price is best)
enum class BookSide : std::uint8_t {
    Bid = 0,
    Ask = 1
};

/// Explicit outcome for structural side operations (insert/remove).
/// Avoids exceptions for expected conditions like duplicate keys or missing levels.
enum class SideOperationStatus : std::uint8_t {
    Success = 0,
    DuplicateLevel = 1,
    LevelNotFound = 2
};

constexpr const char* to_string(BookSide side) noexcept {
    switch (side) {
        case BookSide::Bid: return "Bid";
        case BookSide::Ask: return "Ask";
    }
    return "Unknown";
}

constexpr const char* to_string(SideOperationStatus status) noexcept {
    switch (status) {
        case SideOperationStatus::Success: return "Success";
        case SideOperationStatus::DuplicateLevel: return "DuplicateLevel";
        case SideOperationStatus::LevelNotFound: return "LevelNotFound";
    }
    return "Unknown";
}

} // namespace lob::order_book::sides
