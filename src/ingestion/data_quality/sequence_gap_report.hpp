#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "ingestion/sequence_integrity/sequence_integrity_coordinator.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"

namespace lob::ingestion::data_quality {

enum class SequenceQualityLevel {
    Clean,
    Warning,
    Degraded,
    Critical,
    Unknown
};

inline std::string to_string(SequenceQualityLevel level) {
    switch (level) {
        case SequenceQualityLevel::Clean: return "CLEAN";
        case SequenceQualityLevel::Warning: return "WARNING";
        case SequenceQualityLevel::Degraded: return "DEGRADED";
        case SequenceQualityLevel::Critical: return "CRITICAL";
        case SequenceQualityLevel::Unknown: return "UNKNOWN";
    }
    return "UNKNOWN";
}

struct SequenceGapDetail {
    std::string gap_id;
    std::string ingestion_run_id;
    std::string source_id;
    std::string scope_id;
    std::uint64_t missing_start{0};
    std::uint64_t missing_end{0};
    std::uint64_t missing_count{0};
    sequence_integrity::GapSeverity severity{sequence_integrity::GapSeverity::Warning};
    sequence_integrity::GapStatus status{sequence_integrity::GapStatus::Open};
    std::optional<std::int64_t> detected_at_timestamp_ns;
};

struct SequenceGapReport {
    std::uint64_t total_gaps{0};
    std::uint64_t total_missing_sequences{0};
    std::uint64_t maximum_gap_size{0};
    double average_gap_size{0.0};
    std::uint64_t open_gaps{0};
    std::uint64_t recovered_gaps{0};
    std::uint64_t unresolved_gaps{0};
    std::uint64_t incomplete_interval_count{0};
    SequenceQualityLevel quality_level{SequenceQualityLevel::Clean};
    std::unordered_map<std::string, std::uint64_t> gaps_by_scope;
    std::vector<SequenceGapDetail> gap_details;
};

class SequenceGapReportBuilder {
public:
    static SequenceGapReport build(const std::string& run_id,
                                   const sequence_integrity::SequenceIntegrityReportBundle& bundle);
};

} // namespace lob::ingestion::data_quality
