#pragma once

#include "ingestion/sources/common/source_error.hpp"
#include "replay/window/replay_window_config.hpp"
#include "replay/window/replay_window_diagnostics.hpp"

namespace lob::replay::window {

class ReplayWindowValidator {
public:
    [[nodiscard]] static lob::ingestion::sources::Result<void> validate(
        const ReplayWindowConfiguration& config,
        ReplayWindowDiagnosticsCollector* diagnostics = nullptr);
};

} // namespace lob::replay::window
