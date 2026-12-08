#pragma once

#include <string>
#include <vector>

#include "ingestion/data_quality/duplicate_event_report.hpp"
#include "ingestion/data_quality/record_count_summary.hpp"
#include "ingestion/data_quality/rejection_report.hpp"
#include "ingestion/data_quality/sequence_gap_report.hpp"
#include "ingestion/data_quality/source_coverage_report.hpp"
#include "ingestion/data_quality/timestamp_anomaly_report.hpp"

namespace lob::ingestion::data_quality {

enum class DimensionStatus {
    Pass,
    Warning,
    Fail,
    Unknown,
    NotApplicable
};

inline std::string to_string(DimensionStatus st) {
    switch (st) {
        case DimensionStatus::Pass: return "PASS";
        case DimensionStatus::Warning: return "WARNING";
        case DimensionStatus::Fail: return "FAIL";
        case DimensionStatus::Unknown: return "UNKNOWN";
        case DimensionStatus::NotApplicable: return "NOT_APPLICABLE";
    }
    return "UNKNOWN";
}

enum class DatasetQualityClassification {
    High,
    Acceptable,
    Degraded,
    Unsuitable,
    Unknown
};

inline std::string to_string(DatasetQualityClassification c) {
    switch (c) {
        case DatasetQualityClassification::High: return "HIGH";
        case DatasetQualityClassification::Acceptable: return "ACCEPTABLE";
        case DatasetQualityClassification::Degraded: return "DEGRADED";
        case DatasetQualityClassification::Unsuitable: return "UNSUITABLE";
        case DatasetQualityClassification::Unknown: return "UNKNOWN";
    }
    return "UNKNOWN";
}

struct QualityDimensionResult {
    std::string dimension;
    DimensionStatus status{DimensionStatus::Pass};
    std::string reason;
};

struct QualityAssessmentReport {
    DatasetQualityClassification classification{DatasetQualityClassification::Unknown};
    std::vector<QualityDimensionResult> dimensions;
};

class DataQualityAssessmentEngine {
public:
    static QualityAssessmentReport assess(const RecordCountSummary& counts,
                                          const RejectionReport& rejections,
                                          const SequenceGapReport& gaps,
                                          const DuplicateEventReport& duplicates,
                                          const TimestampAnomalyReport& timestamps,
                                          const SourceCoverageReport& coverage,
                                          const std::string& config_fingerprint);
};

} // namespace lob::ingestion::data_quality
