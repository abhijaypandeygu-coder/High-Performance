#pragma once

#include <cstdint>

namespace lob::order_book::core {

/// Integer quantity representation used in M03.
using Quantity = std::uint64_t;

/// Active resting order count at a price level.
using OrderCount = std::uint64_t;

/// Unique order identifier.
using OrderId = std::uint64_t;

} // namespace lob::order_book::core
