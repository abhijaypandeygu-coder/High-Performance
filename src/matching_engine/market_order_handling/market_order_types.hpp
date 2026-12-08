#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "matching_engine/limit_order_matching/matching_types.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::matching_engine::market_order_handling {

enum class MarketExecutionStatus : std::uint8_t {
    Filled = 0,
    PartiallyFilled,
    Unfilled,
    CancelledRemainder,
    Rejected,
    Interrupted
};

enum class TerminationReason : std::uint8_t {
    QuantityFilled = 0,
    NoOpposingLiquidity,
    LiquidityExhausted,
    VenuePolicyStop,
    RiskPolicyStop,
    InvalidRequest
};

enum class RemainderDecision : std::uint8_t {
    CancelRemainder = 0,
    RejectIfUnfilled = 1,
    VenueDefined = 2
};

struct MarketOrderRequest {
    order_book::core::OrderId order_id{0};
    std::string instrument_id;
    order_book::sides::BookSide side{order_book::sides::BookSide::Bid};
    order_book::core::Quantity requested_quantity{0};
    RemainderDecision remainder_decision{RemainderDecision::CancelRemainder};
    std::uint64_t arrival_sequence{0};
    std::string source_id;
};

/// Exact rational VWAP using 64-bit-safe accumulation (stores scaled double for display).
struct ExecutionVwap {
    bool available{false};
    std::int64_t notional_numerator{0};
    std::uint64_t quantity_denominator{0};
    bool overflowed{false};

    double to_double() const noexcept {
        if (!available || quantity_denominator == 0) {
            return 0.0;
        }
        return static_cast<double>(notional_numerator) /
               static_cast<double>(quantity_denominator);
    }
};

struct MarketExecutionResult {
    order_book::core::OrderId incoming_order_id{0};
    std::string instrument_id;
    order_book::sides::BookSide side{order_book::sides::BookSide::Bid};

    order_book::core::Quantity requested_quantity{0};
    order_book::core::Quantity executed_quantity{0};
    order_book::core::Quantity remaining_quantity{0};
    order_book::core::Quantity cancelled_quantity{0};

    std::size_t fill_count{0};
    std::size_t price_levels_consumed{0};
    std::size_t resting_orders_consumed{0};

    ExecutionVwap vwap{};
    MarketExecutionStatus status{MarketExecutionStatus::Rejected};
    TerminationReason termination_reason{TerminationReason::InvalidRequest};
    std::vector<limit_order_matching::PendingFill> fills;
    std::string error_message;

    bool ok() const noexcept {
        return status != MarketExecutionStatus::Rejected &&
               status != MarketExecutionStatus::Interrupted;
    }
};

} // namespace lob::matching_engine::market_order_handling
