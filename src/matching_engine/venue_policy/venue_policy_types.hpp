#pragma once

#include <cstdint>
#include <optional>
#include <string>

#include "matching_engine/price_time_priority/priority_types.hpp"
#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::matching_engine::venue_policy {

enum class VenueOrderType : std::uint8_t {
    Limit = 0,
    Market = 1,
    Stop = 2,
    StopLimit = 3,
    Pegged = 4,
    Iceberg = 5,
    AuctionLimit = 6
};

enum class VenueTif : std::uint8_t {
    GTC = 0,
    IOC = 1,
    FOK = 2,
    DAY = 3,
    GTD = 4
};

enum class StpIdentityScope : std::uint8_t {
    Account = 0,
    Trader = 1,
    Strategy = 2,
    AccountAndTrader = 3
};

enum class StpAction : std::uint8_t {
    CancelAggressing = 0,
    CancelResting = 1,
    CancelBoth = 2,
    DecrementBoth = 3,
    Allow = 4
};

enum class PriceBandBoundaryPolicy : std::uint8_t {
    Inclusive = 0,
    Exclusive = 1
};

enum class MissingReferencePolicy : std::uint8_t {
    Reject = 0,
    Disabled = 1,
    PauseMatching = 2
};

enum class PolicyDecisionAction : std::uint8_t {
    Allow = 0,
    Reject = 1,
    Cancel = 2,
    CancelResting = 3,
    CancelBoth = 4,
    DecrementBoth = 5,
    Expire = 6
};

enum class PolicyReasonCode : std::uint8_t {
    None = 0,
    UnsupportedOrderType,
    UnsupportedTif,
    MissingGtdExpiry,
    ExpiredOrder,
    MissingDaySession,
    QuantityBelowMin,
    QuantityAboveMax,
    PriceBandLowerViolation,
    PriceBandUpperViolation,
    MissingReferencePrice,
    SelfTradePrevented,
    SessionClosed,
    UnsupportedPriorityMethod,
    InvalidConfig
};

struct OrderIdentityMetadata {
    std::string account_id;
    std::string trader_id;
    std::string strategy_id;
};

struct PolicyOrderContext {
    order_book::core::OrderId order_id{0};
    std::string instrument_id;
    VenueOrderType order_type{VenueOrderType::Limit};
    VenueTif tif{VenueTif::GTC};
    order_book::sides::BookSide side{order_book::sides::BookSide::Bid};
    std::optional<order_book::core::PriceTick> limit_price;
    order_book::core::Quantity quantity{0};
    std::int64_t simulation_timestamp_ns{0};
    std::optional<std::int64_t> expiration_timestamp_ns;
    std::string session_id;
    OrderIdentityMetadata identity;
};

struct PolicyDecision {
    std::uint64_t decision_id{0};
    order_book::core::OrderId order_id{0};
    order_book::core::OrderId resting_order_id{0};
    std::string instrument_id;
    std::string venue_id;
    std::uint32_t policy_version{1};
    PolicyDecisionAction action{PolicyDecisionAction::Allow};
    std::optional<StpAction> stp_action;
    PolicyReasonCode reason_code{PolicyReasonCode::None};
    std::string reason_message;
    order_book::core::Quantity prevented_quantity{0};
    std::int64_t simulation_timestamp_ns{0};

    bool allowed() const noexcept { return action == PolicyDecisionAction::Allow; }
};

} // namespace lob::matching_engine::venue_policy
