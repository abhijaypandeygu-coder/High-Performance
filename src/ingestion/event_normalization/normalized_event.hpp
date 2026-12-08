#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/sequence_integrity/sequence_integrity_coordinator.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"
#include "ingestion/timestamps/engine/timestamp_result.hpp"

namespace lob::ingestion::event_normalization {

struct PriceLevel {
    std::int64_t price_ticks{0};
    std::int64_t quantity_units{0};
    std::optional<std::uint32_t> order_count;
    std::optional<std::uint32_t> level_position;
    std::optional<std::string> order_id;
};

struct AddOrderEvent {
    std::string order_id;
    CanonicalSide side{CanonicalSide::Unknown};
    std::int64_t price_ticks{0};
    std::int64_t quantity_units{0};
    std::optional<std::string> order_type;
    std::optional<std::string> time_in_force;
    bool is_aggregate{false};
    std::optional<std::string> raw_price;
    std::optional<std::string> raw_quantity;
    std::optional<std::string> raw_side;
};

struct CancelOrderEvent {
    std::optional<std::string> order_id;
    CanonicalSide side{CanonicalSide::Unknown};
    std::optional<std::int64_t> price_ticks;
    std::optional<std::int64_t> canceled_quantity_units;
    std::optional<std::int64_t> remaining_quantity_units;
    CancellationSemantics semantics{CancellationSemantics::Unknown};
    std::optional<std::string> raw_side;
    std::optional<std::string> raw_quantity;
};

struct ModifyOrderEvent {
    std::string order_id;
    CanonicalSide side{CanonicalSide::Unknown};
    std::optional<std::int64_t> new_price_ticks;
    std::optional<std::int64_t> new_quantity_units;
    std::optional<std::int64_t> previous_price_ticks;
    std::optional<std::int64_t> previous_quantity_units;
    ModificationType modification_type{ModificationType::Unknown};
    ModificationSemantics semantics{ModificationSemantics::Unknown};
    std::optional<std::string> new_order_id;
    std::optional<std::string> raw_side;
    std::optional<std::string> raw_price;
    std::optional<std::string> raw_quantity;
};

struct TradeEvent {
    std::optional<std::string> trade_id;
    std::int64_t price_ticks{0};
    std::int64_t quantity_units{0};
    AggressorSide aggressor_side{AggressorSide::Unknown};
    TradeCondition condition{TradeCondition::Regular};
    std::optional<std::string> maker_order_id;
    std::optional<std::string> taker_order_id;
    std::optional<std::string> buy_order_id;
    std::optional<std::string> sell_order_id;
    std::optional<std::string> original_trade_id;
    bool is_correction_or_cancellation{false};
    std::optional<std::string> raw_aggressor_side;
    std::optional<std::string> raw_condition;
    std::optional<std::string> raw_price;
    std::optional<std::string> raw_quantity;
};

struct DepthSnapshotEvent {
    SnapshotType snapshot_type{SnapshotType::FullDepth};
    SnapshotCompleteness completeness{SnapshotCompleteness::Unknown};
    bool is_l3{false};
    std::optional<std::uint64_t> snapshot_sequence;
    std::optional<std::uint32_t> depth_levels;
    std::vector<PriceLevel> bids;
    std::vector<PriceLevel> asks;
};

using EventPayload = std::variant<
    AddOrderEvent,
    CancelOrderEvent,
    ModifyOrderEvent,
    TradeEvent,
    DepthSnapshotEvent>;

struct NormalizedSourceMetadata {
    std::string source_id;
    std::string provider_id;
    std::string feed_id;
    std::string source_instrument_id;
    std::string raw_event_type;
    std::uint64_t source_record_index{0};
    std::string raw_metadata;
};

struct NormalizedSequenceMetadata {
    std::optional<std::uint64_t> sequence_number;
    std::string scope_id;
    sequence_integrity::OrderingClassification ordering{
        sequence_integrity::OrderingClassification::Initial};
    sequence_integrity::ContinuityState continuity_state{
        sequence_integrity::ContinuityState::Uninitialized};
    sequence_integrity::SequenceDisposition disposition{
        sequence_integrity::SequenceDisposition::Accept};
    sequence_integrity::DuplicateClassification duplicate_status{
        sequence_integrity::DuplicateClassification::None};
    bool has_gap{false};
    bool is_out_of_order{false};
    bool is_duplicate{false};
    std::string payload_fingerprint;

    [[nodiscard]] static NormalizedSequenceMetadata from_sequence_result(
        const sequence_integrity::SequenceIntegrityEventResult& res) {
        NormalizedSequenceMetadata meta;
        meta.sequence_number = res.parsed_sequence.value;
        if (res.scope.has_value()) {
            meta.scope_id = res.scope->canonical_id();
        }
        meta.ordering = res.ordering.classification;
        meta.continuity_state = res.continuity.new_state;
        meta.disposition = res.final_disposition;
        meta.duplicate_status = res.duplicate.classification;
        meta.has_gap = res.gap.gap_detected;
        meta.is_out_of_order =
            res.ordering.classification == sequence_integrity::OrderingClassification::OutOfOrder ||
            res.ordering.classification == sequence_integrity::OrderingClassification::LateArrival;
        meta.is_duplicate =
            res.duplicate.classification != sequence_integrity::DuplicateClassification::None;
        meta.payload_fingerprint = res.payload_fingerprint;
        return meta;
    }
};

struct NormalizationMetadata {
    std::string mapping_profile_id;
    std::string mapping_profile_version;
    std::string instrument_metadata_version;
    std::string normalizer_version{"1.0.0"};
    std::uint64_t normalization_latency_ns{0};
    std::vector<NormalizationWarning> warnings;
};

struct NormalizedMarketEvent {
    std::string event_id;
    std::string instrument_id;
    std::string venue_id;
    std::string symbol;
    CanonicalEventType event_type{CanonicalEventType::Unknown};
    EventPayload payload;
    timestamps::NormalizedTimestampSet timestamps;
    std::optional<std::int64_t> primary_event_time_ns;
    NormalizedSourceMetadata source;
    NormalizedSequenceMetadata sequence;
    NormalizationMetadata normalization;
};

struct NormalizationResult {
    NormalizationStatus status{NormalizationStatus::Failed};
    std::optional<NormalizedMarketEvent> event;
    std::vector<NormalizationError> errors;
    std::vector<NormalizationWarning> warnings;

    [[nodiscard]] bool ok() const noexcept {
        return status != NormalizationStatus::Failed && event.has_value();
    }
};

} // namespace lob::ingestion::event_normalization
