#pragma once

#include <cstdint>
#include <string>

#include "replay/dispatch/event_dispatch_types.hpp"

namespace lob::replay::dispatch {

struct EventContext {
    std::uint64_t replay_sequence{0};
    std::int64_t simulation_time_ns{0};
    std::int64_t event_time_ns{0};
    std::string replay_run_id;
    std::string source_id;
    std::string instrument_id;
    BackPressureState back_pressure_state{BackPressureState::Normal};
};

} // namespace lob::replay::dispatch
