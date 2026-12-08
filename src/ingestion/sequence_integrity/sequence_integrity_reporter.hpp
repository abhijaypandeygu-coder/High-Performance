#pragma once

#include <cstddef>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include "ingestion/sequence_integrity/continuity_validator.hpp"
#include "ingestion/sequence_integrity/incomplete_interval_tracker.hpp"
#include "ingestion/sequence_integrity/recovery_marker_manager.hpp"
#include "ingestion/sequence_integrity/sequence_integrity_metrics.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"
#include "ingestion/sources/common/source_error.hpp"

namespace lob::ingestion::sequence_integrity {

struct SequenceIntegrityReportBundle {
    SequenceIntegrityMetricsSnapshot metrics;
    nlohmann::json metrics_json;
    std::vector<SequenceAnomaly> anomalies;
    std::vector<SequenceGap> gaps;
    std::vector<RecoveryAuditEntry> recovery_audit;
    std::vector<TrackedIncompleteInterval> intervals;
    std::vector<ContinuitySummary> continuity_summaries;
};

class SequenceIntegrityReporter {
public:
    SequenceIntegrityReporter() = default;

    [[nodiscard]] static nlohmann::json anomaly_to_json(const SequenceAnomaly& anomaly);
    [[nodiscard]] static nlohmann::json gap_to_json(const SequenceGap& gap);
    [[nodiscard]] static nlohmann::json recovery_audit_to_json(const RecoveryAuditEntry& entry);
    [[nodiscard]] static nlohmann::json interval_to_json(const TrackedIncompleteInterval& tracked);
    [[nodiscard]] static nlohmann::json continuity_to_json(const ContinuitySummary& summary);

    // Exports all diagnostic records as newline-delimited JSON (JSONL).
    // Returns the total number of JSONL lines written.
    [[nodiscard]] sources::Result<std::size_t> export_jsonl(
        const std::string& output_path,
        const SequenceIntegrityReportBundle& bundle) const;

    // Exports diagnostic anomaly/gap/interval summary to Parquet when LOB_HAS_PARQUET is defined.
    // Returns the number of rows written, or a Configuration error if Parquet support is disabled.
    [[nodiscard]] sources::Result<std::size_t> export_parquet(
        const std::string& output_path,
        const SequenceIntegrityReportBundle& bundle) const;
};

} // namespace lob::ingestion::sequence_integrity
