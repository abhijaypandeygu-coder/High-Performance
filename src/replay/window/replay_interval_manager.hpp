#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include "ingestion/data_quality/dataset_manifest.hpp"
#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/window/replay_window_config.hpp"
#include "replay/window/replay_window_diagnostics.hpp"
#include "replay/window/replay_window_result.hpp"

namespace lob::replay::window {

class ReplayIntervalManager {
public:
    [[nodiscard]] static std::optional<std::int64_t> duration_to_ns(
        std::uint64_t value,
        DurationUnit unit) noexcept;

    [[nodiscard]] static std::vector<ReplayInterval> resolve_intervals(
        const ReplayWindowConfiguration& config,
        const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
        const lob::ingestion::data_quality::DatasetManifest* manifest = nullptr,
        ReplayWindowDiagnosticsCollector* diagnostics = nullptr);
};

} // namespace lob::replay::window
