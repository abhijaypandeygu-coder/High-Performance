#pragma once

#include <cstdint>
#include <string>

#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::matching_engine::trade_generation {

inline constexpr std::uint32_t kTradeSchemaVersion = 1;

enum class TradeValidationError : std::uint8_t {
    None = 0,
    InvalidFillId,
    InvalidOrderIds,
    SameMakerAndTaker,
    InstrumentMismatch,
    InvalidQuantity,
    InvalidPrice,
    MissingTimestamp,
    DuplicateFill,
    SequenceExhausted
};

enum class PublicationStatus : std::uint8_t {
    Pending = 0,
    Published = 1,
    Failed = 2
};

struct TradeRecord {
    std::string trade_id;
    std::uint64_t trade_sequence{0};
    std::uint64_t fill_id{0};
    order_book::core::OrderId maker_order_id{0};
    order_book::core::OrderId taker_order_id{0};
    order_book::sides::BookSide maker_side{order_book::sides::BookSide::Ask};
    order_book::sides::BookSide taker_side{order_book::sides::BookSide::Bid};
    std::string instrument_id;
    order_book::core::PriceTick execution_price_ticks{0};
    order_book::core::Quantity execution_quantity{0};
    __int128 execution_notional{0};
    std::int64_t simulation_timestamp_ns{0};
    std::uint64_t matching_sequence{0};
    std::string replay_run_id;
    std::string venue_id{"LOCAL_SIM"};
    std::string priority_policy_id{"STANDARD_PRICE_TIME"};
    std::uint32_t schema_version{kTradeSchemaVersion};
};

struct TradeGeneratedEvent {
    std::string event_id;
    std::uint32_t event_schema_version{kTradeSchemaVersion};
    std::string trade_id;
    std::uint64_t fill_id{0};
    std::string instrument_id;
    order_book::core::OrderId maker_order_id{0};
    order_book::core::OrderId taker_order_id{0};
    order_book::core::PriceTick execution_price_ticks{0};
    order_book::core::Quantity execution_quantity{0};
    std::int64_t simulation_timestamp_ns{0};
    std::uint64_t trade_sequence{0};
    std::uint64_t matching_sequence{0};
};

struct TradeAuditRecord {
    std::uint64_t audit_id{0};
    std::string trade_id;
    std::uint64_t fill_id{0};
    bool committed{false};
    PublicationStatus publication_status{PublicationStatus::Pending};
    std::string diagnostic_message;
    std::int64_t timestamp_ns{0};
};

struct TradeCreationResult {
    bool accepted{false};
    bool duplicate_detected{false};
    TradeValidationError error{TradeValidationError::None};
    std::string trade_id;
    std::uint64_t fill_id{0};
    PublicationStatus publication_status{PublicationStatus::Pending};
    std::string message;
};

} // namespace lob::matching_engine::trade_generation
