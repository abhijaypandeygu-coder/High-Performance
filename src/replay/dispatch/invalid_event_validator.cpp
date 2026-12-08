#include "replay/dispatch/invalid_event_validator.hpp"

#include <variant>

namespace lob::replay::dispatch {

using lob::ingestion::event_normalization::AddOrderEvent;
using lob::ingestion::event_normalization::CancelOrderEvent;
using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::event_normalization::DepthSnapshotEvent;
using lob::ingestion::event_normalization::ModifyOrderEvent;
using lob::ingestion::event_normalization::NormalizedMarketEvent;
using lob::ingestion::event_normalization::TradeEvent;

ValidationOutcome InvalidEventValidator::validate(const NormalizedMarketEvent& event) const {
    if (event.event_id.empty()) {
        return ValidationOutcome::fail("MISSING_EVENT_ID", "event_id must not be empty");
    }

    if (event.instrument_id.empty() && event.symbol.empty()) {
        return ValidationOutcome::fail(
            "MISSING_INSTRUMENT", "instrument_id or symbol must be non-empty");
    }

    if (event.event_type == CanonicalEventType::Unknown) {
        return ValidationOutcome::fail(
            "UNKNOWN_EVENT_TYPE", "event_type must not be Unknown");
    }

    bool payload_matches = false;
    switch (event.event_type) {
        case CanonicalEventType::AddOrder:
            payload_matches = std::holds_alternative<AddOrderEvent>(event.payload);
            break;
        case CanonicalEventType::CancelOrder:
            payload_matches = std::holds_alternative<CancelOrderEvent>(event.payload);
            break;
        case CanonicalEventType::ModifyOrder:
            payload_matches = std::holds_alternative<ModifyOrderEvent>(event.payload);
            break;
        case CanonicalEventType::Trade:
            payload_matches = std::holds_alternative<TradeEvent>(event.payload);
            break;
        case CanonicalEventType::DepthSnapshot:
            payload_matches = std::holds_alternative<DepthSnapshotEvent>(event.payload);
            break;
        case CanonicalEventType::Unknown:
            payload_matches = false;
            break;
    }

    if (!payload_matches) {
        return ValidationOutcome::fail(
            "PAYLOAD_TYPE_MISMATCH",
            "event_type does not match active std::variant payload alternative");
    }

    const bool has_valid_exchange_ts =
        event.timestamps.exchange_timestamp.epoch_nanoseconds.has_value() &&
        *event.timestamps.exchange_timestamp.epoch_nanoseconds > 0;
    const bool has_valid_receive_ts =
        event.timestamps.receive_timestamp.epoch_nanoseconds.has_value() &&
        *event.timestamps.receive_timestamp.epoch_nanoseconds > 0;
    const bool has_valid_primary_ts =
        event.primary_event_time_ns.has_value() &&
        *event.primary_event_time_ns > 0;

    if (!has_valid_exchange_ts && !has_valid_receive_ts && !has_valid_primary_ts) {
        return ValidationOutcome::fail(
            "INVALID_TIMESTAMP",
            "at least one of exchange_timestamp, receive_timestamp, or primary_event_time_ns must be > 0");
    }

    switch (event.event_type) {
        case CanonicalEventType::AddOrder: {
            const auto& add = std::get<AddOrderEvent>(event.payload);
            if (add.quantity_units <= 0) {
                return ValidationOutcome::fail(
                    "INVALID_QUANTITY", "AddOrder quantity_units must be positive");
            }
            if (add.price_ticks < 0) {
                return ValidationOutcome::fail(
                    "INVALID_PRICE", "AddOrder price_ticks must be non-negative");
            }
            break;
        }
        case CanonicalEventType::Trade: {
            const auto& trade = std::get<TradeEvent>(event.payload);
            if (trade.quantity_units <= 0) {
                return ValidationOutcome::fail(
                    "INVALID_QUANTITY", "Trade quantity_units must be positive");
            }
            if (trade.price_ticks < 0) {
                return ValidationOutcome::fail(
                    "INVALID_PRICE", "Trade price_ticks must be non-negative");
            }
            break;
        }
        case CanonicalEventType::CancelOrder: {
            const auto& cancel = std::get<CancelOrderEvent>(event.payload);
            if (cancel.canceled_quantity_units.has_value() &&
                *cancel.canceled_quantity_units < 0) {
                return ValidationOutcome::fail(
                    "INVALID_QUANTITY", "CancelOrder canceled_quantity_units must be non-negative");
            }
            if (cancel.price_ticks.has_value() && *cancel.price_ticks < 0) {
                return ValidationOutcome::fail(
                    "INVALID_PRICE", "CancelOrder price_ticks must be non-negative");
            }
            break;
        }
        case CanonicalEventType::ModifyOrder: {
            const auto& mod = std::get<ModifyOrderEvent>(event.payload);
            if (mod.new_quantity_units.has_value() && *mod.new_quantity_units < 0) {
                return ValidationOutcome::fail(
                    "INVALID_QUANTITY", "ModifyOrder new_quantity_units must be non-negative");
            }
            if (mod.new_price_ticks.has_value() && *mod.new_price_ticks < 0) {
                return ValidationOutcome::fail(
                    "INVALID_PRICE", "ModifyOrder new_price_ticks must be non-negative");
            }
            break;
        }
        case CanonicalEventType::DepthSnapshot: {
            const auto& snap = std::get<DepthSnapshotEvent>(event.payload);
            for (const auto& level : snap.bids) {
                if (level.price_ticks < 0) {
                    return ValidationOutcome::fail(
                        "INVALID_PRICE", "DepthSnapshot bid price_ticks must be non-negative");
                }
                if (level.quantity_units < 0) {
                    return ValidationOutcome::fail(
                        "INVALID_QUANTITY", "DepthSnapshot bid quantity_units must be non-negative");
                }
            }
            for (const auto& level : snap.asks) {
                if (level.price_ticks < 0) {
                    return ValidationOutcome::fail(
                        "INVALID_PRICE", "DepthSnapshot ask price_ticks must be non-negative");
                }
                if (level.quantity_units < 0) {
                    return ValidationOutcome::fail(
                        "INVALID_QUANTITY", "DepthSnapshot ask quantity_units must be non-negative");
                }
            }
            break;
        }
        case CanonicalEventType::Unknown:
            break;
    }

    return ValidationOutcome::ok();
}

} // namespace lob::replay::dispatch
