#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "ingestion/timestamps/engine/timestamp_result.hpp"

namespace lob::ingestion::data_quality {

enum class FeedDepthCapability {
    Unknown,
    L1,
    L2,
    L3
};

inline std::string to_string(FeedDepthCapability cap) {
    switch (cap) {
        case FeedDepthCapability::Unknown: return "UNKNOWN";
        case FeedDepthCapability::L1: return "L1";
        case FeedDepthCapability::L2: return "L2";
        case FeedDepthCapability::L3: return "L3";
    }
    return "UNKNOWN";
}

enum class CoverageStatus {
    CompleteObserved,
    PartialObserved,
    Unknown
};

inline std::string to_string(CoverageStatus st) {
    switch (st) {
        case CoverageStatus::CompleteObserved: return "COMPLETE_OBSERVED";
        case CoverageStatus::PartialObserved: return "PARTIAL_OBSERVED";
        case CoverageStatus::Unknown: return "UNKNOWN";
    }
    return "UNKNOWN";
}

struct TimeRange {
    std::optional<std::int64_t> start_ns;
    std::optional<std::int64_t> end_ns;
};

struct SourceCoverageReport {
    std::vector<std::string> configured_sources;
    std::vector<std::string> observed_sources;
    std::vector<std::string> configured_instruments;
    std::vector<std::string> observed_instruments;

    double source_availability_pct{0.0};
    double instrument_coverage_pct{0.0};

    TimeRange requested_time_range;
    TimeRange observed_exchange_range;
    TimeRange observed_receive_range;
    TimeRange observed_ingestion_range;

    std::unordered_map<std::string, std::uint64_t> event_type_counts;
    FeedDepthCapability depth_capability{FeedDepthCapability::Unknown};
    std::uint32_t max_observed_depth{0};
    CoverageStatus coverage_status{CoverageStatus::Unknown};
};

class SourceCoverageAnalyzer {
public:
    void set_configured_scope(std::vector<std::string> sources,
                              std::vector<std::string> instruments,
                              TimeRange requested_range = {},
                              FeedDepthCapability depth_cap = FeedDepthCapability::Unknown);

    void observe_event(const event_normalization::NormalizedMarketEvent& ev,
                       const timestamps::NormalizedTimestampSet& ts);

    [[nodiscard]] SourceCoverageReport build() const;

private:
    static void update_range(TimeRange& range, std::optional<std::int64_t> ts);

    std::vector<std::string> configured_sources_;
    std::vector<std::string> configured_instruments_;
    std::unordered_set<std::string> observed_sources_;
    std::unordered_set<std::string> observed_instruments_;

    TimeRange requested_range_;
    TimeRange exchange_range_;
    TimeRange receive_range_;
    TimeRange ingestion_range_;

    std::unordered_map<std::string, std::uint64_t> event_type_counts_;
    FeedDepthCapability depth_cap_{FeedDepthCapability::Unknown};
    std::uint32_t max_observed_depth_{0};
};

} // namespace lob::ingestion::data_quality
