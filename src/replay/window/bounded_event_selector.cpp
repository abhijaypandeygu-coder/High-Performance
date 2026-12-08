#include "replay/window/bounded_event_selector.hpp"

#include <string>

namespace lob::replay::window {

std::uint64_t BoundedEventSelector::resolve_event_ordinal(
    std::size_t event_index,
    const lob::replay::ordering::OrderingResult* ordering_result) noexcept {
    if (ordering_result != nullptr && event_index < ordering_result->decisions.size()) {
        return ordering_result->decisions[event_index].output_ordinal;
    }
    return static_cast<std::uint64_t>(event_index);
}

BoundedSelectionResult BoundedEventSelector::select(
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
    const std::vector<std::size_t>& candidate_indices,
    const BoundedSelectionConfig& config,
    const lob::replay::ordering::OrderingResult* ordering_result,
    const std::unordered_map<std::size_t, std::uint64_t>* event_to_window) {
    BoundedSelectionResult result;

    if (config.max_events.has_value() && *config.max_events == 0) {
        result.excluded_by_global_cap = static_cast<std::uint64_t>(candidate_indices.size());
        return result;
    }

    std::unordered_map<std::string, std::uint64_t> instrument_counts;
    std::unordered_map<std::uint64_t, std::uint64_t> window_counts;

    for (std::size_t i = 0; i < candidate_indices.size(); ++i) {
        const std::size_t idx = candidate_indices[i];
        if (idx >= events.size()) {
            continue;
        }

        if (config.start_ordinal.has_value()) {
            const std::uint64_t ordinal = resolve_event_ordinal(idx, ordering_result);
            if (ordinal < *config.start_ordinal) {
                ++result.excluded_by_start_ordinal;
                continue;
            }
        }

        if (config.max_events.has_value() && result.selected_indices.size() >= *config.max_events) {
            result.excluded_by_global_cap += static_cast<std::uint64_t>(candidate_indices.size() - i);
            break;
        }

        if (config.max_events_per_instrument.has_value()) {
            const std::string& inst_id = events[idx].instrument_id;
            const std::uint64_t current = instrument_counts[inst_id];
            if (current >= *config.max_events_per_instrument) {
                ++result.excluded_by_instrument_cap;
                continue;
            }
        }

        std::optional<std::uint64_t> window_idx;
        if (event_to_window != nullptr) {
            const auto it = event_to_window->find(idx);
            if (it != event_to_window->end()) {
                window_idx = it->second;
            }
        }

        if (config.max_events_per_window.has_value() && window_idx.has_value()) {
            const std::uint64_t current = window_counts[*window_idx];
            if (current >= *config.max_events_per_window) {
                ++result.excluded_by_window_cap;
                continue;
            }
        }

        result.selected_indices.push_back(idx);
        if (config.max_events_per_instrument.has_value()) {
            ++instrument_counts[events[idx].instrument_id];
        }
        if (config.max_events_per_window.has_value() && window_idx.has_value()) {
            ++window_counts[*window_idx];
        }
    }

    return result;
}

} // namespace lob::replay::window
