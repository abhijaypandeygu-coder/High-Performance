#pragma once

#include <cstdint>
#include <string>

#include "ingestion/sources/common/source_error.hpp"
#include "replay/dispatch/event_dispatch_types.hpp"

namespace lob::replay::dispatch {

struct EventDispatchConfig {
    ErrorPolicy error_policy{ErrorPolicy::QuarantineAndContinue};
    BackPressurePolicy back_pressure_policy{BackPressurePolicy::Block};
    HandlerExecutionMode execution_mode{HandlerExecutionMode::Synchronous};
    std::uint64_t high_watermark_queue_depth{1024};
    std::uint64_t low_watermark_queue_depth{256};
    std::uint64_t max_handler_execution_ns{50'000'000};
    bool allow_unhandled_events{true};
    bool enable_validation{true};
    std::string quarantine_directory{"data/quarantine/dispatch"};
    std::string run_id{"default_dispatch_run"};
    bool fail_on_duplicate_handler_id{true};

    [[nodiscard]] static lob::ingestion::sources::Result<EventDispatchConfig> load_from_json(
        const std::string& path);

    [[nodiscard]] static lob::ingestion::sources::Result<EventDispatchConfig> load_from_json_string(
        const std::string& json_text);

    [[nodiscard]] lob::ingestion::sources::Result<void> validate() const;

    [[nodiscard]] std::string to_json() const;
};

} // namespace lob::replay::dispatch
