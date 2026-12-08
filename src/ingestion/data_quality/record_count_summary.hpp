#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>

#include "ingestion/data_quality/ingestion_run_metadata.hpp"

namespace lob::ingestion::data_quality {

struct StageCounter {
    std::uint64_t input_count{0};
    std::uint64_t accepted_count{0};
    std::uint64_t rejected_count{0};
    std::uint64_t pending_count{0};

    [[nodiscard]] bool reconciles() const noexcept {
        return input_count == (accepted_count + rejected_count + pending_count);
    }

    [[nodiscard]] double acceptance_rate_pct() const noexcept {
        if (input_count == 0) return 0.0;
        return (static_cast<double>(accepted_count) / static_cast<double>(input_count)) * 100.0;
    }
};

struct RecordCountSummary {
    std::uint64_t total_received{0};
    std::uint64_t total_accepted{0};
    std::uint64_t total_rejected{0};
    std::uint64_t total_pending{0};
    std::uint64_t processing_attempts{0};
    double acceptance_rate_pct{0.0};
    double rejection_rate_pct{0.0};

    std::unordered_map<std::string, StageCounter> stage_counters;
    std::unordered_map<std::string, std::uint64_t> accepted_by_source;
    std::unordered_map<std::string, std::uint64_t> accepted_by_instrument;
    std::unordered_map<std::string, std::uint64_t> accepted_by_event_type;
};

class RecordCountAggregator {
public:
    void record_stage_outcome(PipelineStage stage,
                              bool accepted,
                              bool rejected,
                              bool pending = false);

    void record_final_outcome(const std::string& source_id,
                              const std::string& instrument_id,
                              const std::string& event_type,
                              bool accepted,
                              bool is_retry = false);

    [[nodiscard]] RecordCountSummary build_summary() const;

private:
    std::uint64_t total_received_{0};
    std::uint64_t total_accepted_{0};
    std::uint64_t total_rejected_{0};
    std::uint64_t total_pending_{0};
    std::uint64_t processing_attempts_{0};

    std::unordered_map<std::string, StageCounter> stage_counters_;
    std::unordered_map<std::string, std::uint64_t> accepted_by_source_;
    std::unordered_map<std::string, std::uint64_t> accepted_by_instrument_;
    std::unordered_map<std::string, std::uint64_t> accepted_by_event_type_;
};

} // namespace lob::ingestion::data_quality
