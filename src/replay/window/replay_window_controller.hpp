#pragma once

#include <vector>

#include "ingestion/data_quality/dataset_manifest.hpp"
#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/ordering/ordering_types.hpp"
#include "replay/window/bounded_event_selector.hpp"
#include "replay/window/replay_window_config.hpp"
#include "replay/window/replay_window_result.hpp"

namespace lob::replay::window {

class ReplayWindowController {
public:
    [[nodiscard]] ReplayWindowResult apply(
        const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
        const ReplayWindowConfiguration& config,
        const BoundedSelectionConfig& bounds = {},
        const lob::ingestion::data_quality::DatasetManifest* manifest = nullptr) const;

    [[nodiscard]] ReplayWindowResult apply(
        const lob::replay::ordering::OrderingResult& ordering_result,
        const ReplayWindowConfiguration& config,
        const BoundedSelectionConfig& bounds = {},
        const lob::ingestion::data_quality::DatasetManifest* manifest = nullptr) const;

private:
    [[nodiscard]] ReplayWindowResult apply_impl(
        const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
        const lob::replay::ordering::OrderingResult* ordering_result,
        const ReplayWindowConfiguration& config,
        const BoundedSelectionConfig& bounds,
        const lob::ingestion::data_quality::DatasetManifest* manifest) const;
};

} // namespace lob::replay::window
