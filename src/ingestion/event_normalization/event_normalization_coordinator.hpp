#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "ingestion/event_normalization/event_normalization_metrics.hpp"
#include "ingestion/event_normalization/event_normalization_reporter.hpp"
#include "ingestion/event_normalization/instrument_id_resolver.hpp"
#include "ingestion/event_normalization/mapping_profile_registry.hpp"
#include "ingestion/event_normalization/normalized_event.hpp"
#include "ingestion/sequence_integrity/sequence_integrity_coordinator.hpp"
#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/timestamps/engine/timestamp_result.hpp"
#include "ingestion/validation/engine/validation_report.hpp"

namespace lob::ingestion::event_normalization {

struct EventNormalizationCoordinatorConfig {
    bool reject_invalid_upstream_validation{true};
    bool reject_excluded_sequence_events{true};
    bool reject_quarantined_sequence_events{true};
    bool require_valid_timestamp{false};
    std::string normalizer_version{"1.0.0"};
    std::size_t latency_window_capacity{4096};
    std::size_t max_diagnostic_entries{10000};
};

struct BatchNormalizationResult {
    std::vector<NormalizationResult> results;
    std::vector<NormalizedMarketEvent> normalized_events;
    std::size_t normalized_count{0};
    std::size_t warning_count{0};
    std::size_t failed_count{0};
};

class EventNormalizationCoordinator {
public:
    EventNormalizationCoordinator(
        MappingProfileRegistry profile_registry,
        InstrumentIdResolver instrument_resolver,
        EventNormalizationCoordinatorConfig config = {});

    // Full 16-step M01.05 pipeline consuming M01.01, M01.02, M01.03, and M01.04 outputs.
    [[nodiscard]] NormalizationResult normalize_record(
        const sources::RawMarketRecord& record,
        const validation::ValidationReport* validation_report,
        const timestamps::NormalizedTimestampSet& timestamps,
        const sequence_integrity::SequenceIntegrityEventResult* sequence_result,
        std::uint64_t record_index = 0);

    // Convenience overload when all 4 upstream objects are passed by const reference.
    [[nodiscard]] NormalizationResult normalize_record(
        const sources::RawMarketRecord& record,
        const validation::ValidationReport& validation_report,
        const timestamps::NormalizedTimestampSet& timestamps,
        const sequence_integrity::SequenceIntegrityEventResult& sequence_result,
        std::uint64_t record_index = 0);

    // Batch normalization over aligned upstream vectors.
    [[nodiscard]] BatchNormalizationResult normalize_batch(
        const std::vector<sources::RawMarketRecord>& records,
        const std::vector<validation::ValidationReport>* validation_reports,
        const std::vector<timestamps::NormalizedTimestampSet>& timestamps,
        const std::vector<sequence_integrity::SequenceIntegrityEventResult>* sequence_results,
        std::uint64_t starting_record_index = 0);

    [[nodiscard]] const EventNormalizationMetrics& metrics() const noexcept { return metrics_; }
    [[nodiscard]] const MappingProfileRegistry& profile_registry() const noexcept {
        return profile_registry_;
    }
    [[nodiscard]] const InstrumentIdResolver& instrument_resolver() const noexcept {
        return instrument_resolver_;
    }
    [[nodiscard]] const std::vector<NormalizationDiagnosticEntry>& diagnostics() const noexcept {
        return diagnostics_;
    }
    [[nodiscard]] const EventNormalizationCoordinatorConfig& config() const noexcept {
        return config_;
    }

    void reset_metrics_and_diagnostics();

private:
    struct ExtractedSourceContext {
        std::string provider_id;
        std::string feed_id;
        std::string exchange_id;
    };

    [[nodiscard]] static ExtractedSourceContext extract_source_context(
        const sources::RawMarketRecord& record);

    [[nodiscard]] static std::optional<std::int64_t> select_primary_timestamp_ns(
        const timestamps::NormalizedTimestampSet& ts);

    [[nodiscard]] static std::string build_deterministic_event_id(
        const std::string& source_id,
        const std::string& instrument_id,
        CanonicalEventType event_type,
        std::uint64_t record_index,
        const std::optional<std::uint64_t>& sequence_number);

    void record_diagnostic_if_needed(
        const sources::RawMarketRecord& record,
        std::uint64_t record_index,
        const NormalizationResult& result);

    MappingProfileRegistry profile_registry_;
    InstrumentIdResolver instrument_resolver_;
    EventNormalizationCoordinatorConfig config_;
    EventNormalizationMetrics metrics_;
    std::vector<NormalizationDiagnosticEntry> diagnostics_;
};

} // namespace lob::ingestion::event_normalization
