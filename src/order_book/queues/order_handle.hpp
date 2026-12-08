#pragma once

#include <cstdint>
#include <string>

#include "order_book/core/quantity.hpp"

namespace lob::order_book::queues {

/// Generation-protected handle to an active resting order in a queue.
/// Prevents stale handles from referencing reused order IDs or deleted orders.
struct OrderHandle {
    core::OrderId order_id{0};
    std::uint32_t generation{0};

    constexpr bool valid() const noexcept { return order_id != 0 && generation != 0; }
    constexpr bool operator==(const OrderHandle& other) const noexcept = default;
};

enum class OrderQueueError : std::uint8_t {
    None = 0,
    DuplicateOrderId = 1,
    OrderNotFound = 2,
    InvalidHandle = 3,
    StaleHandle = 4,
    InvalidPriceLevel = 5,
    InvalidSide = 6,
    InvalidQuantity = 7,
    InvalidPriority = 8,
    AlreadyQueued = 9,
    QueueEmpty = 10,
    QueueInvariantViolation = 11,
    IndexMismatch = 12,
    AggregateMismatch = 13
};

struct OrderQueueOpResult {
    OrderQueueError error{OrderQueueError::None};
    OrderHandle handle{};
    std::string message;

    constexpr bool ok() const noexcept { return error == OrderQueueError::None; }
};

constexpr const char* to_string(OrderQueueError err) noexcept {
    switch (err) {
        case OrderQueueError::None: return "None";
        case OrderQueueError::DuplicateOrderId: return "DuplicateOrderId";
        case OrderQueueError::OrderNotFound: return "OrderNotFound";
        case OrderQueueError::InvalidHandle: return "InvalidHandle";
        case OrderQueueError::StaleHandle: return "StaleHandle";
        case OrderQueueError::InvalidPriceLevel: return "InvalidPriceLevel";
        case OrderQueueError::InvalidSide: return "InvalidSide";
        case OrderQueueError::InvalidQuantity: return "InvalidQuantity";
        case OrderQueueError::InvalidPriority: return "InvalidPriority";
        case OrderQueueError::AlreadyQueued: return "AlreadyQueued";
        case OrderQueueError::QueueEmpty: return "QueueEmpty";
        case OrderQueueError::QueueInvariantViolation: return "QueueInvariantViolation";
        case OrderQueueError::IndexMismatch: return "IndexMismatch";
        case OrderQueueError::AggregateMismatch: return "AggregateMismatch";
    }
    return "Unknown";
}

} // namespace lob::order_book::queues
