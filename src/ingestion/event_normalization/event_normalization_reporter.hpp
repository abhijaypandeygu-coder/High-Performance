#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "ingestion/sources/common/source_error.hpp"

namespace lob::ingestion::event_normalization {

struct NormalizationDiagnosticEntry {
    std::uint64_t record_index{0};
    std::string source_id;
    std::string raw_instrument_id;
    std::string raw_event_type;
    NormalizationStatus status{NormalizationStatus::Failed};
    std::vector<NormalizationError> errors;
    std::vector<NormalizationWarning> warnings;
};

class EventNormalizationReporter {
public:
    EventNormalizationReporter() = default;

    [[nodiscard]] static nlohmann::json payload_to_json(
        CanonicalEventType event_type,
        const EventPayload& payload);

    [[nodiscard]] static nlohmann::json event_to_json(
        const NormalizedMarketEvent& event);

    [[nodiscard]] static nlohmann::json diagnostic_to_json(
        const NormalizationDiagnosticEntry& entry);

    [[nodiscard]] sources::Result<std::size_t> export_events_jsonl(
        const std::string& output_path,
        const std::vector<NormalizedMarketEvent>& events) const;

    [[nodiscard]] sources::Result<std::size_t> export_diagnostics_jsonl(
        const std::string& output_path,
        const std::vector<NormalizationDiagnosticEntry>& diagnostics,
        const nlohmann::json& metrics_json) const;

    // Exports normalized events to Parquet when LOB_HAS_PARQUET is defined.
    // Authoritative integer columns: price_ticks (int64) and quantity_units (int64),
    // never display strings.
    [[nodiscard]] sources::Result<std::size_t> export_events_parquet(
        const std::string& output_path,
        const std::vector<NormalizedMarketEvent>& events) const;
};

} // namespace lob::ingestion::event_normalization
