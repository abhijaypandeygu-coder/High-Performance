#pragma once

#include <cstddef>
#include <unordered_set>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/window/replay_window_config.hpp"
#include "replay/window/replay_window_diagnostics.hpp"
#include "replay/window/replay_window_result.hpp"

namespace lob::replay::window {

enum class EventTypeFilterDecision {
    Include,
    Exclude,
    Fail
};

class EventTypeFilter {
public:
    explicit EventTypeFilter(const ReplayWindowConfiguration& config);

    EventTypeFilter(
        FilterMode mode,
        const std::vector<lob::ingestion::event_normalization::CanonicalEventType>& event_types,
        UnknownIdentifierPolicy unknown_policy = UnknownIdentifierPolicy::ExcludeAndReport);

    [[nodiscard]] EventTypeFilterDecision evaluate(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
        std::size_t event_index,
        ReplayWindowDiagnosticsCollector* diagnostics = nullptr) const;

    [[nodiscard]] FilterMode mode() const noexcept { return mode_; }

private:
    FilterMode mode_{FilterMode::All};
    std::unordered_set<lob::ingestion::event_normalization::CanonicalEventType> event_types_;
    UnknownIdentifierPolicy unknown_policy_{UnknownIdentifierPolicy::ExcludeAndReport};
};

} // namespace lob::replay::window
