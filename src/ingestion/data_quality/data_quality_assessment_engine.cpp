#include "ingestion/data_quality/quality_assessment.hpp"

namespace lob::ingestion::data_quality {

QualityAssessmentReport DataQualityAssessmentEngine::assess(
    const RecordCountSummary& counts,
    const RejectionReport& rejections,
    const SequenceGapReport& gaps,
    const DuplicateEventReport& duplicates,
    const TimestampAnomalyReport& timestamps,
    const SourceCoverageReport& coverage,
    const std::string& config_fingerprint) {
    QualityAssessmentReport rep;

    if (counts.total_received == 0) {
        rep.classification = DatasetQualityClassification::Unknown;
        rep.dimensions.push_back({"dataset_records", DimensionStatus::Unknown, "No records received"});
        return rep;
    }

    auto add_dim = [&](std::string name, DimensionStatus st, std::string reason) {
        rep.dimensions.push_back(QualityDimensionResult{std::move(name), st, std::move(reason)});
    };

    // 1. Schema & Normalization Validity
    if (rejections.total_rejected_records == 0) {
        add_dim("schema_and_normalization_validity", DimensionStatus::Pass, "Zero rejected records");
    } else if (rejections.rejection_rate_pct > 5.0) {
        add_dim("schema_and_normalization_validity", DimensionStatus::Fail, "Rejection rate exceeds 5%");
    } else {
        add_dim("schema_and_normalization_validity", DimensionStatus::Warning, "Non-zero rejected records");
    }

    // 2. Timestamp Integrity
    if (timestamps.parsing_failure_count > 0 || timestamps.missing_timestamp_count > 0) {
        add_dim("timestamp_integrity", DimensionStatus::Fail, "Missing or unparseable timestamps detected");
    } else if (timestamps.total_anomaly_count > 0) {
        add_dim("timestamp_integrity", DimensionStatus::Warning, "Timestamp consistency warnings detected");
    } else {
        add_dim("timestamp_integrity", DimensionStatus::Pass, "All timestamps valid");
    }

    // 3. Sequence Integrity
    if (gaps.quality_level == SequenceQualityLevel::Critical) {
        add_dim("sequence_integrity", DimensionStatus::Fail, "Critical sequence gaps detected");
    } else if (gaps.quality_level == SequenceQualityLevel::Degraded ||
               gaps.quality_level == SequenceQualityLevel::Warning) {
        add_dim("sequence_integrity", DimensionStatus::Warning, "Sequence gaps or unresolved intervals detected");
    } else if (gaps.quality_level == SequenceQualityLevel::Unknown) {
        add_dim("sequence_integrity", DimensionStatus::Unknown, "Sequence continuity unknown");
    } else {
        add_dim("sequence_integrity", DimensionStatus::Pass, "Sequence stream continuous");
    }

    // 4. Duplicate-Event Integrity
    if (duplicates.conflicting_duplicate_count > 0) {
        add_dim("duplicate_integrity", DimensionStatus::Fail, "Conflicting duplicate payloads detected");
    } else if (duplicates.total_duplicate_records > 0) {
        add_dim("duplicate_integrity", DimensionStatus::Warning, "Exact/potential duplicates detected");
    } else {
        add_dim("duplicate_integrity", DimensionStatus::Pass, "No duplicates detected");
    }

    // 5. Source Coverage
    if (coverage.coverage_status == CoverageStatus::Unknown) {
        add_dim("source_coverage", DimensionStatus::Unknown, "Coverage unknown");
    } else if (coverage.coverage_status == CoverageStatus::PartialObserved) {
        add_dim("source_coverage", DimensionStatus::Warning, "Partial source/instrument coverage");
    } else {
        add_dim("source_coverage", DimensionStatus::Pass, "Configured sources and instruments observed");
    }

    // 6. Provenance Completeness
    if (config_fingerprint.empty()) {
        add_dim("provenance_completeness", DimensionStatus::Fail, "Missing configuration fingerprint");
    } else {
        add_dim("provenance_completeness", DimensionStatus::Pass, "Configuration fingerprint present");
    }

    bool any_fail = false;
    bool any_warn = false;
    for (const auto& d : rep.dimensions) {
        if (d.status == DimensionStatus::Fail) any_fail = true;
        if (d.status == DimensionStatus::Warning) any_warn = true;
    }

    if (any_fail) {
        rep.classification = DatasetQualityClassification::Unsuitable;
    } else if (any_warn) {
        rep.classification = DatasetQualityClassification::Degraded;
    } else {
        rep.classification = DatasetQualityClassification::High;
    }

    return rep;
}

} // namespace lob::ingestion::data_quality
