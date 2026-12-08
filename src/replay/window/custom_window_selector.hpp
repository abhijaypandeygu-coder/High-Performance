#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <unordered_map>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/window/replay_window_diagnostics.hpp"
#include "replay/window/replay_window_result.hpp"

namespace lob::replay::window {

struct CustomWindowSelectionResult {
    std::vector<std::size_t> selected_indices;
    std::vector<ReplayInterval> intervals;
    std::unordered_map<std::size_t, std::uint64_t> event_to_window_index;
    std::uint64_t excluded_out_of_window{0};
    std::uint64_t deduplicated_matches{0};
};

class CustomWindowSelector {
public:
    [[nodiscard]] static std::optional<std::int64_t> extract_timestamp(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
        TimestampField field) noexcept;

    [[nodiscard]] static bool matches_window(
        std::int64_t timestamp_ns,
        const TimeWindow& window) noexcept;

    [[nodiscard]] static CustomWindowSelectionResult select(
        const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
        const std::vector<std::size_t>& candidate_indices,
        const std::vector<TimeWindow>& windows,
        TimestampField timestamp_field,
        ReplayWindowDiagnosticsCollector* diagnostics = nullptr);
};

} // namespace lob::replay::window
