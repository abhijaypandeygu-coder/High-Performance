#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <unordered_map>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/ordering/ordering_types.hpp"

namespace lob::replay::window {

struct BoundedSelectionConfig {
    std::optional<std::uint64_t> start_ordinal;
    std::optional<std::uint64_t> max_events;
    std::optional<std::uint64_t> max_events_per_instrument;
    std::optional<std::uint64_t> max_events_per_window;
};

struct BoundedSelectionResult {
    std::vector<std::size_t> selected_indices;
    std::uint64_t excluded_by_start_ordinal{0};
    std::uint64_t excluded_by_global_cap{0};
    std::uint64_t excluded_by_instrument_cap{0};
    std::uint64_t excluded_by_window_cap{0};
};

class BoundedEventSelector {
public:
    [[nodiscard]] static std::uint64_t resolve_event_ordinal(
        std::size_t event_index,
        const lob::replay::ordering::OrderingResult* ordering_result) noexcept;

    [[nodiscard]] static BoundedSelectionResult select(
        const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
        const std::vector<std::size_t>& candidate_indices,
        const BoundedSelectionConfig& config,
        const lob::replay::ordering::OrderingResult* ordering_result = nullptr,
        const std::unordered_map<std::size_t, std::uint64_t>* event_to_window = nullptr);
};

} // namespace lob::replay::window
