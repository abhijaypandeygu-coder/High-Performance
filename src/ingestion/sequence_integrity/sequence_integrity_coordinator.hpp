#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "ingestion/sequence_integrity/continuity_validator.hpp"
#include "ingestion/sequence_integrity/duplicate_detector.hpp"
#include "ingestion/sequence_integrity/event_fingerprint.hpp"
#include "ingestion/sequence_integrity/incomplete_interval_tracker.hpp"
#include "ingestion/sequence_integrity/out_of_order_detector.hpp"
#include "ingestion/sequence_integrity/recovery_marker_manager.hpp"
#include "ingestion/sequence_integrity/sequence_config.hpp"
#include "ingestion/sequence_integrity/sequence_gap_detector.hpp"
#include "ingestion/sequence_integrity/sequence_integrity_metrics.hpp"
#include "ingestion/sequence_integrity/sequence_integrity_reporter.hpp"
#include "ingestion/sequence_integrity/sequence_parser.hpp"
#include "ingestion/sequence_integrity/sequence_scope.hpp"
#include "ingestion/sequence_integrity/sequence_scope_resolver.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"
#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/timestamps/engine/timestamp_result.hpp"

namespace lob::ingestion::sequence_integrity {

struct SequenceCoordinatorOptions {
    EventFingerprintConfig fingerprint_config{};
    GapDetectorOptions gap_detector_options{};
    RecoveryManagerConfig recovery_config{};
    IncompleteIntervalTrackerConfig interval_config{};
    std::size_t latency_window_capacity{4096};
    std::size_t max_stored_anomalies{10000};
    std::size_t max_stored_gaps{10000};
};

struct SequenceIntegrityEventResult {
    bool enabled{true};
    std::uint64_t record_index{0};
    std::optional<SequenceScopeKey> scope;
    ParsedSequence parsed_sequence;
    std::string payload_fingerprint;
    DuplicateCheckResult duplicate;
    GapCheckResult gap;
    OrderingCheckResult ordering;
    ContinuityTransitionResult continuity;
    std::optional<TrackedIncompleteInterval> opened_interval;
    SequenceDisposition final_disposition{SequenceDisposition::Accept};
    std::vector<SequenceAnomaly> anomalies;
};

class SequenceIntegrityCoordinator {
public:
    explicit SequenceIntegrityCoordinator(
        SequenceIntegrityConfig config = {},
        SequenceCoordinatorOptions options = {});

    [[nodiscard]] SequenceIntegrityEventResult process_record(
        const sources::RawMarketRecord& record,
        const std::optional<timestamps::NormalizedTimestampSet>& timestamps = std::nullopt,
        const std::unordered_map<std::string, std::string>& extra_metadata = {});

    [[nodiscard]] RecoveryEvaluationResult process_recovery_marker(
        const SequenceScopeKey& scope,
        RecoveryMarker marker,
        const RecoveryVerificationContext& verification = {},
        const TimestampDomainSnapshot& timestamps = {});

    std::size_t finalize_run(
        const TimestampDomainSnapshot& end_timestamps = {},
        const std::string& notes = "closed at end of run without recovery");

    [[nodiscard]] SequenceIntegrityReportBundle build_report_bundle() const;

    [[nodiscard]] const SequenceIntegrityConfig& config() const noexcept { return config_; }
    [[nodiscard]] const SequenceIntegrityMetrics& metrics() const noexcept { return metrics_; }
    [[nodiscard]] const DuplicateDetector& duplicate_detector() const noexcept { return duplicate_detector_; }
    [[nodiscard]] const SequenceGapDetector& gap_detector() const noexcept { return gap_detector_; }
    [[nodiscard]] const OutOfOrderDetector& out_of_order_detector() const noexcept { return out_of_order_detector_; }
    [[nodiscard]] const ContinuityValidator& continuity_validator() const noexcept { return continuity_validator_; }
    [[nodiscard]] const RecoveryMarkerManager& recovery_manager() const noexcept { return recovery_manager_; }
    [[nodiscard]] const IncompleteIntervalTracker& interval_tracker() const noexcept { return interval_tracker_; }

    [[nodiscard]] const std::vector<SequenceAnomaly>& anomalies() const noexcept { return anomalies_; }
    [[nodiscard]] const std::vector<SequenceGap>& gaps() const noexcept { return gaps_; }

    void reset();

private:
    static SequenceDisposition combine_disposition(
        SequenceDisposition current,
        SequenceDisposition candidate) noexcept;

    static TimestampDomainSnapshot extract_timestamp_domains(
        const std::optional<timestamps::NormalizedTimestampSet>& timestamps) noexcept;

    static std::optional<std::int64_t> primary_timestamp_ns(
        const std::optional<timestamps::NormalizedTimestampSet>& timestamps) noexcept;

    void store_anomaly(const SequenceAnomaly& anomaly);
    void store_gap(const SequenceGap& gap);

    SequenceIntegrityConfig config_;
    SequenceCoordinatorOptions options_;

    SequenceParser parser_;
    SequenceScopeResolver scope_resolver_;
    EventFingerprintGenerator fingerprint_generator_;
    DuplicateDetector duplicate_detector_;
    SequenceGapDetector gap_detector_;
    OutOfOrderDetector out_of_order_detector_;
    ContinuityValidator continuity_validator_;
    RecoveryMarkerManager recovery_manager_;
    IncompleteIntervalTracker interval_tracker_;
    SequenceIntegrityMetrics metrics_;

    std::uint64_t record_counter_{0};
    std::uint64_t local_anomaly_counter_{0};
    std::unordered_map<std::string, std::uint64_t> synthetic_seq_by_scope_;
    std::vector<SequenceAnomaly> anomalies_;
    std::vector<SequenceGap> gaps_;
};

} // namespace lob::ingestion::sequence_integrity
