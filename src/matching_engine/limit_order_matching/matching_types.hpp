#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/queues/order_handle.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::matching_engine::limit_order_matching {

enum class TimeInForce : std::uint8_t {
    GTC = 0, // Good Till Cancelled (rest residual)
    IOC = 1, // Immediate or Cancel (cancel residual)
    FOK = 2  // Fill or Kill (all-or-nothing)
};

enum class MatchingStatus : std::uint8_t {
    Filled = 0,
    PartiallyFilledResting,
    PartiallyFilledCancelled,
    Resting,
    CancelledNoLiquidity,
    RejectedInvalidOrder,
    RejectedInvalidPrice,
    RejectedInsufficientLiquidityFok,
    InternalError
};

struct IncomingLimitOrder {
    order_book::core::OrderId order_id{0};
    std::string instrument_id;
    order_book::sides::BookSide side{order_book::sides::BookSide::Bid};
    order_book::core::PriceTick limit_price{0};
    order_book::core::Quantity original_quantity{0};
    TimeInForce time_in_force{TimeInForce::GTC};
    order_book::core::PriceTick tick_size{1};
    std::uint64_t arrival_sequence{0};
};

struct PendingFill {
    order_book::core::OrderId incoming_order_id{0};
    order_book::core::OrderId resting_order_id{0};
    order_book::sides::BookSide aggressor_side{order_book::sides::BookSide::Bid};
    order_book::core::PriceTick execution_price{0};
    order_book::core::Quantity executed_quantity{0};
    std::uint64_t matching_sequence{0};
};

struct MatchingResult {
    MatchingStatus status{MatchingStatus::InternalError};
    order_book::core::OrderId incoming_order_id{0};
    order_book::core::Quantity original_quantity{0};
    order_book::core::Quantity executed_quantity{0};
    order_book::core::Quantity residual_quantity{0};
    bool rested{false};
    bool residual_cancelled{false};
    std::optional<order_book::queues::OrderHandle> resting_handle;
    std::vector<PendingFill> fills;
    std::string error_message;

    bool ok() const noexcept {
        return status != MatchingStatus::RejectedInvalidOrder &&
               status != MatchingStatus::RejectedInvalidPrice &&
               status != MatchingStatus::InternalError;
    }
};

} // namespace lob::matching_engine::limit_order_matching
