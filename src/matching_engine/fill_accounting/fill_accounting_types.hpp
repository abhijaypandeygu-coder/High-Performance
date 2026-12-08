#pragma once

#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <vector>

#include "matching_engine/market_order_handling/market_order_types.hpp"
#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::matching_engine::fill_accounting {

enum class AccountingError : std::uint8_t {
    None = 0,
    ZeroOrInvalidQuantity,
    DuplicateFillId,
    OverfillOrder,
    OverfillParent,
    OrderNotRegistered,
    ParentNotRegistered,
    DuplicateOrderId,
    NotionalOverflow,
    QuantityOverflow,
    InvalidAmendment
};

struct FillRecord {
    std::uint64_t fill_id{0};
    std::uint64_t execution_sequence{0};
    order_book::core::OrderId incoming_order_id{0};
    order_book::core::OrderId resting_order_id{0};
    std::optional<order_book::core::OrderId> parent_order_id;
    std::string instrument_id;
    order_book::sides::BookSide side{order_book::sides::BookSide::Bid};
    order_book::core::PriceTick execution_price_ticks{0};
    order_book::core::Quantity execution_quantity{0};
    std::int64_t simulation_timestamp_ns{0};
};

struct OrderExecutionAccounting {
    order_book::core::OrderId order_id{0};
    std::optional<order_book::core::OrderId> parent_order_id;
    order_book::core::Quantity original_requested_quantity{0};
    order_book::core::Quantity authorized_quantity{0};
    order_book::core::Quantity filled_quantity{0};
    order_book::core::Quantity remaining_quantity{0};
    order_book::core::Quantity cancelled_quantity{0};
    bool rejected{false};

    __int128 cumulative_notional{0};
    std::size_t fill_count{0};
    std::uint64_t last_execution_sequence{0};
    std::vector<FillRecord> fills;

    market_order_handling::ExecutionVwap vwap() const noexcept {
        market_order_handling::ExecutionVwap v;
        if (filled_quantity == 0) {
            return v;
        }
        v.available = true;
        v.quantity_denominator = filled_quantity;
        if (cumulative_notional > static_cast<__int128>(std::numeric_limits<std::int64_t>::max()) ||
            cumulative_notional < static_cast<__int128>(std::numeric_limits<std::int64_t>::min())) {
            v.overflowed = true;
        } else {
            v.notional_numerator = static_cast<std::int64_t>(cumulative_notional);
        }
        return v;
    }
};

struct ParentExecutionAccounting {
    order_book::core::OrderId parent_order_id{0};
    order_book::core::Quantity authorized_quantity{0};
    order_book::core::Quantity filled_quantity{0};
    order_book::core::Quantity remaining_quantity{0};
    order_book::core::Quantity cancelled_quantity{0};
    order_book::core::Quantity rejected_quantity{0};
    __int128 cumulative_notional{0};
    std::size_t child_order_count{0};
    std::size_t filled_child_order_count{0};
    std::size_t total_fill_count{0};

    double completion_percentage() const noexcept {
        if (authorized_quantity == 0) {
            return 0.0;
        }
        return (static_cast<double>(filled_quantity) * 100.0) /
               static_cast<double>(authorized_quantity);
    }

    market_order_handling::ExecutionVwap vwap() const noexcept {
        market_order_handling::ExecutionVwap v;
        if (filled_quantity == 0) {
            return v;
        }
        v.available = true;
        v.quantity_denominator = filled_quantity;
        if (cumulative_notional > static_cast<__int128>(std::numeric_limits<std::int64_t>::max()) ||
            cumulative_notional < static_cast<__int128>(std::numeric_limits<std::int64_t>::min())) {
            v.overflowed = true;
        } else {
            v.notional_numerator = static_cast<std::int64_t>(cumulative_notional);
        }
        return v;
    }
};

struct FillApplicationResult {
    AccountingError error{AccountingError::None};
    std::uint64_t fill_id{0};
    bool accepted{false};
    bool duplicate{false};
    order_book::core::Quantity updated_filled_quantity{0};
    order_book::core::Quantity updated_remaining_quantity{0};
    std::string message;

    bool ok() const noexcept { return error == AccountingError::None; }
};

} // namespace lob::matching_engine::fill_accounting
