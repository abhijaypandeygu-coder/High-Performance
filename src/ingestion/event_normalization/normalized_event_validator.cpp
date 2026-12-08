#include "ingestion/event_normalization/normalized_event_validator.hpp"

#include <cstdint>
#include <string>
#include <unordered_set>
#include <variant>

namespace lob::ingestion::event_normalization {

namespace {

constexpr const char* kComponent = "NormalizedEventValidator";

void add_error(
    EventValidationResult& result,
    NormalizationErrorCode code,
    std::string field,
    std::string message,
    std::string raw_value = {}) {
    result.errors.push_back(NormalizationError{
        code,
        std::move(field),
        std::move(message),
        std::move(raw_value),
        kComponent
    });
}

void add_warning(
    EventValidationResult& result,
    std::string code,
    std::string field,
    std::string message,
    std::string raw_value = {}) {
    result.warnings.push_back(NormalizationWarning{
        std::move(code),
        std::move(field),
        std::move(message),
        std::move(raw_value),
        kComponent
    });
}

bool payload_matches_event_type(CanonicalEventType event_type, const EventPayload& payload) noexcept {
    switch (event_type) {
        case CanonicalEventType::AddOrder:
            return std::holds_alternative<AddOrderEvent>(payload);
        case CanonicalEventType::CancelOrder:
            return std::holds_alternative<CancelOrderEvent>(payload);
        case CanonicalEventType::ModifyOrder:
            return std::holds_alternative<ModifyOrderEvent>(payload);
        case CanonicalEventType::Trade:
            return std::holds_alternative<TradeEvent>(payload);
        case CanonicalEventType::DepthSnapshot:
            return std::holds_alternative<DepthSnapshotEvent>(payload);
        case CanonicalEventType::Unknown:
            return false;
    }
    return false;
}

void validate_add_order(
    const AddOrderEvent& ev,
    const InstrumentReference* instrument,
    const MappingProfile* profile,
    EventValidationResult& result) {
    if (ev.is_aggregate && profile != nullptr && !profile->allow_aggregate_add_orders) {
        add_error(
            result,
            NormalizationErrorCode::AGGREGATE_EVENT_REJECTED,
            "is_aggregate",
            "Aggregate AddOrderEvent is not permitted by MappingProfile");
    }

    if (!ev.is_aggregate && MappingProfile::trim_copy(ev.order_id).empty()) {
        add_error(
            result,
            NormalizationErrorCode::MISSING_ORDER_ID,
            "order_id",
            "Non-aggregate AddOrderEvent must have a non-empty order_id");
    }

    if (ev.side != CanonicalSide::Buy && ev.side != CanonicalSide::Sell) {
        add_error(
            result,
            NormalizationErrorCode::INVALID_SIDE,
            "side",
            "AddOrderEvent side must be Buy or Sell",
            to_string(ev.side));
    }

    if (ev.quantity_units < 0) {
        add_error(
            result,
            NormalizationErrorCode::NEGATIVE_QUANTITY,
            "quantity_units",
            "AddOrderEvent quantity_units must be positive",
            std::to_string(ev.quantity_units));
    } else if (ev.quantity_units == 0) {
        add_error(
            result,
            NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED,
            "quantity_units",
            "AddOrderEvent quantity_units cannot be zero",
            "0");
    }

    if (instrument != nullptr && instrument->require_positive_price && ev.price_ticks <= 0) {
        add_error(
            result,
            NormalizationErrorCode::NEGATIVE_PRICE_PROHIBITED,
            "price_ticks",
            "AddOrderEvent price_ticks must be positive for instrument",
            std::to_string(ev.price_ticks));
    }
}

void validate_cancel_order(
    const CancelOrderEvent& ev,
    const InstrumentReference* instrument,
    EventValidationResult& result) {
    const bool is_level_reduction = (ev.semantics == CancellationSemantics::LevelReduction);

    if (!is_level_reduction &&
        (!ev.order_id.has_value() || MappingProfile::trim_copy(*ev.order_id).empty())) {
        add_error(
            result,
            NormalizationErrorCode::MISSING_ORDER_ID,
            "order_id",
            "Individual-order CancelOrderEvent must have a non-empty order_id");
    }

    if (is_level_reduction) {
        if (ev.side != CanonicalSide::Buy && ev.side != CanonicalSide::Sell) {
            add_error(
                result,
                NormalizationErrorCode::MISSING_SIDE,
                "side",
                "LevelReduction CancelOrderEvent must have Buy or Sell side",
                to_string(ev.side));
        }
        if (!ev.price_ticks.has_value()) {
            add_error(
                result,
                NormalizationErrorCode::MISSING_PRICE,
                "price_ticks",
                "LevelReduction CancelOrderEvent must specify price_ticks");
        }
        if (!ev.canceled_quantity_units.has_value()) {
            add_error(
                result,
                NormalizationErrorCode::MISSING_QUANTITY,
                "canceled_quantity_units",
                "LevelReduction CancelOrderEvent must specify canceled_quantity_units");
        }
    }

    if (ev.canceled_quantity_units.has_value() && *ev.canceled_quantity_units < 0) {
        add_error(
            result,
            NormalizationErrorCode::NEGATIVE_QUANTITY,
            "canceled_quantity_units",
            "CancelOrderEvent canceled_quantity_units cannot be negative",
            std::to_string(*ev.canceled_quantity_units));
    }

    if (ev.remaining_quantity_units.has_value() && *ev.remaining_quantity_units < 0) {
        add_error(
            result,
            NormalizationErrorCode::NEGATIVE_QUANTITY,
            "remaining_quantity_units",
            "CancelOrderEvent remaining_quantity_units cannot be negative",
            std::to_string(*ev.remaining_quantity_units));
    }

    if (ev.semantics == CancellationSemantics::Full &&
        ev.remaining_quantity_units.has_value() &&
        *ev.remaining_quantity_units > 0) {
        add_error(
            result,
            NormalizationErrorCode::INVALID_CANCELLATION_SEMANTICS,
            "remaining_quantity_units",
            "Full cancellation cannot have positive remaining_quantity_units",
            std::to_string(*ev.remaining_quantity_units));
    }

    if (ev.semantics == CancellationSemantics::Partial &&
        !ev.canceled_quantity_units.has_value() &&
        !ev.remaining_quantity_units.has_value()) {
        add_error(
            result,
            NormalizationErrorCode::INVALID_CANCELLATION_SEMANTICS,
            "canceled_quantity_units",
            "Partial cancellation must specify canceled_quantity_units or remaining_quantity_units");
    }

    if (ev.price_ticks.has_value() && instrument != nullptr &&
        instrument->require_positive_price && *ev.price_ticks <= 0) {
        add_error(
            result,
            NormalizationErrorCode::NEGATIVE_PRICE_PROHIBITED,
            "price_ticks",
            "CancelOrderEvent price_ticks must be positive for instrument",
            std::to_string(*ev.price_ticks));
    }
}

void validate_modify_order(
    const ModifyOrderEvent& ev,
    const InstrumentReference* instrument,
    EventValidationResult& result) {
    if (MappingProfile::trim_copy(ev.order_id).empty()) {
        add_error(
            result,
            NormalizationErrorCode::MISSING_ORDER_ID,
            "order_id",
            "ModifyOrderEvent must have a non-empty order_id");
    }

    switch (ev.modification_type) {
        case ModificationType::PriceOnly:
            if (!ev.new_price_ticks.has_value()) {
                add_error(
                    result,
                    NormalizationErrorCode::INVALID_MODIFICATION_PAYLOAD,
                    "new_price_ticks",
                    "PriceOnly ModifyOrderEvent must specify new_price_ticks");
            }
            break;
        case ModificationType::QuantityOnly:
            if (!ev.new_quantity_units.has_value()) {
                add_error(
                    result,
                    NormalizationErrorCode::INVALID_MODIFICATION_PAYLOAD,
                    "new_quantity_units",
                    "QuantityOnly ModifyOrderEvent must specify new_quantity_units");
            }
            break;
        case ModificationType::PriceAndQuantity:
            if (!ev.new_price_ticks.has_value() || !ev.new_quantity_units.has_value()) {
                add_error(
                    result,
                    NormalizationErrorCode::INVALID_MODIFICATION_PAYLOAD,
                    "payload",
                    "PriceAndQuantity ModifyOrderEvent must specify both new_price_ticks and new_quantity_units");
            }
            break;
        case ModificationType::Other:
            break;
        case ModificationType::Unknown:
            if (!ev.new_price_ticks.has_value() && !ev.new_quantity_units.has_value() &&
                !ev.new_order_id.has_value()) {
                add_error(
                    result,
                    NormalizationErrorCode::INVALID_MODIFICATION_PAYLOAD,
                    "modification_type",
                    "ModifyOrderEvent has Unknown modification_type and no modified fields");
            }
            break;
    }

    if (ev.new_quantity_units.has_value()) {
        if (*ev.new_quantity_units < 0) {
            add_error(
                result,
                NormalizationErrorCode::NEGATIVE_QUANTITY,
                "new_quantity_units",
                "ModifyOrderEvent new_quantity_units cannot be negative",
                std::to_string(*ev.new_quantity_units));
        } else if (*ev.new_quantity_units == 0) {
            add_error(
                result,
                NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED,
                "new_quantity_units",
                "ModifyOrderEvent new_quantity_units cannot be zero",
                "0");
        }
    }

    if (ev.new_price_ticks.has_value() && instrument != nullptr &&
        instrument->require_positive_price && *ev.new_price_ticks <= 0) {
        add_error(
            result,
            NormalizationErrorCode::NEGATIVE_PRICE_PROHIBITED,
            "new_price_ticks",
            "ModifyOrderEvent new_price_ticks must be positive for instrument",
            std::to_string(*ev.new_price_ticks));
    }
}

void validate_trade(
    const TradeEvent& ev,
    const InstrumentReference* instrument,
    EventValidationResult& result) {
    if (ev.quantity_units < 0) {
        add_error(
            result,
            NormalizationErrorCode::NEGATIVE_QUANTITY,
            "quantity_units",
            "TradeEvent quantity_units must be positive",
            std::to_string(ev.quantity_units));
    } else if (ev.quantity_units == 0) {
        add_error(
            result,
            NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED,
            "quantity_units",
            "TradeEvent quantity_units cannot be zero",
            "0");
    }

    if (instrument != nullptr && instrument->require_positive_price && ev.price_ticks <= 0) {
        add_error(
            result,
            NormalizationErrorCode::NEGATIVE_PRICE_PROHIBITED,
            "price_ticks",
            "TradeEvent price_ticks must be positive for instrument",
            std::to_string(ev.price_ticks));
    }

    const bool condition_is_corr_or_cancel =
        (ev.condition == TradeCondition::Correction ||
         ev.condition == TradeCondition::Cancellation);

    if (condition_is_corr_or_cancel && !ev.is_correction_or_cancellation) {
        add_error(
            result,
            NormalizationErrorCode::INVARIANT_VIOLATION,
            "is_correction_or_cancellation",
            "TradeEvent with Correction/Cancellation condition must set is_correction_or_cancellation=true");
    }

    if (ev.is_correction_or_cancellation && ev.condition == TradeCondition::Regular) {
        add_error(
            result,
            NormalizationErrorCode::INVARIANT_VIOLATION,
            "condition",
            "TradeEvent flagged as correction/cancellation cannot have Regular trade condition");
    }
}

void validate_snapshot_side(
    const std::vector<PriceLevel>& levels,
    const std::string& side_label,
    bool is_l3,
    SnapshotType snapshot_type,
    const InstrumentReference* instrument,
    EventValidationResult& result) {
    std::unordered_set<std::int64_t> seen_prices;
    std::unordered_set<std::string> seen_order_ids;

    for (std::size_t idx = 0; idx < levels.size(); ++idx) {
        const auto& lvl = levels[idx];
        const std::string prefix = side_label + "[" + std::to_string(idx) + "]";

        if (lvl.quantity_units < 0) {
            add_error(
                result,
                NormalizationErrorCode::INVALID_SNAPSHOT_LEVEL,
                prefix + ".quantity_units",
                "Snapshot level quantity_units cannot be negative",
                std::to_string(lvl.quantity_units));
        } else if (lvl.quantity_units == 0 && snapshot_type != SnapshotType::IncrementalUpdate) {
            add_error(
                result,
                NormalizationErrorCode::INVALID_SNAPSHOT_LEVEL,
                prefix + ".quantity_units",
                "Non-incremental snapshot level quantity_units cannot be zero",
                "0");
        }

        if (instrument != nullptr && instrument->require_positive_price && lvl.price_ticks <= 0) {
            add_error(
                result,
                NormalizationErrorCode::INVALID_SNAPSHOT_LEVEL,
                prefix + ".price_ticks",
                "Snapshot level price_ticks must be positive for instrument",
                std::to_string(lvl.price_ticks));
        }

        if (!is_l3) {
            if (lvl.order_id.has_value() && !MappingProfile::trim_copy(*lvl.order_id).empty()) {
                add_error(
                    result,
                    NormalizationErrorCode::INVARIANT_VIOLATION,
                    prefix + ".order_id",
                    "L2 depth snapshot level must not carry a manufactured order_id",
                    *lvl.order_id);
            }
            if (!seen_prices.insert(lvl.price_ticks).second) {
                add_error(
                    result,
                    NormalizationErrorCode::DUPLICATE_SNAPSHOT_LEVEL,
                    prefix + ".price_ticks",
                    "Duplicate price_ticks in L2 snapshot " + side_label,
                    std::to_string(lvl.price_ticks));
            }
        } else {
            if (!lvl.order_id.has_value() || MappingProfile::trim_copy(*lvl.order_id).empty()) {
                add_error(
                    result,
                    NormalizationErrorCode::MISSING_ORDER_ID,
                    prefix + ".order_id",
                    "L3 depth snapshot level must carry an explicit order_id");
            } else if (!seen_order_ids.insert(*lvl.order_id).second) {
                add_error(
                    result,
                    NormalizationErrorCode::DUPLICATE_SNAPSHOT_LEVEL,
                    prefix + ".order_id",
                    "Duplicate order_id in L3 snapshot " + side_label,
                    *lvl.order_id);
            }
        }
    }
}

void validate_depth_snapshot(
    const DepthSnapshotEvent& ev,
    const InstrumentReference* instrument,
    EventValidationResult& result) {
    if (ev.bids.empty() && ev.asks.empty()) {
        add_error(
            result,
            NormalizationErrorCode::EMPTY_SNAPSHOT,
            "snapshot",
            "DepthSnapshotEvent cannot be empty");
        return;
    }

    validate_snapshot_side(ev.bids, "bids", ev.is_l3, ev.snapshot_type, instrument, result);
    validate_snapshot_side(ev.asks, "asks", ev.is_l3, ev.snapshot_type, instrument, result);

    if (!ev.bids.empty() && !ev.asks.empty()) {
        std::int64_t max_bid = ev.bids.front().price_ticks;
        for (const auto& lvl : ev.bids) {
            if (lvl.price_ticks > max_bid) {
                max_bid = lvl.price_ticks;
            }
        }
        std::int64_t min_ask = ev.asks.front().price_ticks;
        for (const auto& lvl : ev.asks) {
            if (lvl.price_ticks < min_ask) {
                min_ask = lvl.price_ticks;
            }
        }
        if (max_bid >= min_ask) {
            add_warning(
                result,
                "CROSSED_OR_LOCKED_SNAPSHOT",
                "snapshot",
                "DepthSnapshotEvent best bid is greater than or equal to best ask",
                std::to_string(max_bid) + ">=" + std::to_string(min_ask));
        }
    }
}

} // namespace

EventValidationResult NormalizedEventValidator::validate_payload(
    CanonicalEventType event_type,
    const EventPayload& payload,
    const InstrumentReference* instrument,
    const MappingProfile* profile) {
    EventValidationResult result;

    if (event_type == CanonicalEventType::Unknown) {
        add_error(
            result,
            NormalizationErrorCode::UNKNOWN_EVENT_TYPE,
            "event_type",
            "CanonicalEventType cannot be Unknown");
        return result;
    }

    if (!payload_matches_event_type(event_type, payload)) {
        add_error(
            result,
            NormalizationErrorCode::INVARIANT_VIOLATION,
            "payload",
            "EventPayload active variant does not match CanonicalEventType " + to_string(event_type));
        return result;
    }

    std::visit(
        [&](const auto& concrete_payload) {
            using T = std::decay_t<decltype(concrete_payload)>;
            if constexpr (std::is_same_v<T, AddOrderEvent>) {
                validate_add_order(concrete_payload, instrument, profile, result);
            } else if constexpr (std::is_same_v<T, CancelOrderEvent>) {
                validate_cancel_order(concrete_payload, instrument, result);
            } else if constexpr (std::is_same_v<T, ModifyOrderEvent>) {
                validate_modify_order(concrete_payload, instrument, result);
            } else if constexpr (std::is_same_v<T, TradeEvent>) {
                validate_trade(concrete_payload, instrument, result);
            } else if constexpr (std::is_same_v<T, DepthSnapshotEvent>) {
                validate_depth_snapshot(concrete_payload, instrument, result);
            }
        },
        payload);

    result.ok = result.errors.empty();
    return result;
}

EventValidationResult NormalizedEventValidator::validate(
    const NormalizedMarketEvent& event,
    const InstrumentReference* instrument,
    const MappingProfile* profile) {
    EventValidationResult result;

    if (MappingProfile::trim_copy(event.instrument_id).empty()) {
        add_error(
            result,
            NormalizationErrorCode::UNKNOWN_INSTRUMENT,
            "instrument_id",
            "NormalizedMarketEvent must have a non-empty canonical instrument_id");
    }

    if (MappingProfile::trim_copy(event.source.source_id).empty()) {
        add_error(
            result,
            NormalizationErrorCode::MISSING_REQUIRED_FIELD,
            "source.source_id",
            "NormalizedMarketEvent must have a non-empty source_id");
    }

    if (event.primary_event_time_ns.has_value() && *event.primary_event_time_ns <= 0) {
        add_error(
            result,
            NormalizationErrorCode::INVALID_TIMESTAMP,
            "primary_event_time_ns",
            "NormalizedMarketEvent primary_event_time_ns must be positive when present",
            std::to_string(*event.primary_event_time_ns));
    }

    if (MappingProfile::trim_copy(event.normalization.mapping_profile_id).empty()) {
        add_warning(
            result,
            "MISSING_PROFILE_ID_METADATA",
            "normalization.mapping_profile_id",
            "NormalizedMarketEvent normalization.mapping_profile_id is empty");
    }

    const auto payload_res = validate_payload(event.event_type, event.payload, instrument, profile);
    result.errors.insert(result.errors.end(), payload_res.errors.begin(), payload_res.errors.end());
    result.warnings.insert(result.warnings.end(), payload_res.warnings.begin(), payload_res.warnings.end());

    result.ok = result.errors.empty();
    return result;
}

} // namespace lob::ingestion::event_normalization
