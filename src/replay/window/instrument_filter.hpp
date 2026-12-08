#pragma once

#include <cstddef>
#include <string>
#include <unordered_set>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/window/replay_window_config.hpp"
#include "replay/window/replay_window_diagnostics.hpp"
#include "replay/window/replay_window_result.hpp"

namespace lob::replay::window {

enum class InstrumentFilterDecision {
    Include,
    Exclude,
    Fail
};

class InstrumentFilter {
public:
    explicit InstrumentFilter(const ReplayWindowConfiguration& config);

    InstrumentFilter(
        FilterMode mode,
        const std::vector<std::string>& instrument_ids,
        UnknownIdentifierPolicy unknown_policy);

    [[nodiscard]] InstrumentFilterDecision evaluate(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
        std::size_t event_index,
        ReplayWindowDiagnosticsCollector* diagnostics = nullptr) const;

    [[nodiscard]] FilterMode mode() const noexcept { return mode_; }

private:
    FilterMode mode_{FilterMode::All};
    std::unordered_set<std::string> instrument_ids_;
    UnknownIdentifierPolicy unknown_policy_{UnknownIdentifierPolicy::ExcludeAndReport};
};

} // namespace lob::replay::window
