#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/window/replay_window_config.hpp"
#include "replay/window/replay_window_diagnostics.hpp"
#include "replay/window/replay_window_result.hpp"

namespace lob::replay::window {

enum class TimestampFilterDecision {
    Include,
    Exclude,
    Unresolved,
    Fail
};

struct TimestampFilterEvaluation {
    TimestampFilterDecision decision{TimestampFilterDecision::Include};
    std::optional<std::int64_t> timestamp_ns;
    bool missing_or_invalid_timestamp{false};
    bool out_of_range{false};
};

class TimestampRangeFilter {
public:
    explicit TimestampRangeFilter(const ReplayWindowConfiguration& config);

    TimestampRangeFilter(
        TimestampField field,
        std::optional<std::int64_t> start_ns,
        std::optional<std::int64_t> end_ns,
        bool inclusive_start,
        bool inclusive_end,
        MissingTimestampPolicy missing_policy);

    [[nodiscard]] static std::optional<std::int64_t> extract_timestamp_ns(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
        TimestampField field) noexcept;

    [[nodiscard]] TimestampFilterEvaluation evaluate(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
        std::size_t event_index,
        ReplayWindowDiagnosticsCollector* diagnostics = nullptr) const;

    [[nodiscard]] TimestampField timestamp_field() const noexcept { return field_; }

private:
    TimestampField field_{TimestampField::Exchange};
    std::optional<std::int64_t> start_ns_;
    std::optional<std::int64_t> end_ns_;
    bool inclusive_start_{true};
    bool inclusive_end_{true};
    MissingTimestampPolicy missing_policy_{MissingTimestampPolicy::ExcludeAndReport};
};

} // namespace lob::replay::window
