#pragma once

#include "ingestion/sources/common/source_error.hpp"
#include "replay/clock/replay_clock_state.hpp"

#include <cstdint>
#include <string>

namespace lob::replay::clock {

class IReplayClock {
public:
    using ResultVoid = lob::ingestion::sources::Result<void>;
    using ResultEligibility = lob::ingestion::sources::Result<EventEligibility>;

    virtual ~IReplayClock() = default;

    virtual ResultVoid start() = 0;
    virtual ResultVoid pause() = 0;
    virtual ResultVoid resume() = 0;
    virtual ResultVoid stop() = 0;

    virtual ResultVoid set_speed(ReplaySpeed speed, std::string reason = {}) = 0;

    virtual ResultVoid step_one() = 0;
    virtual ResultVoid step_events(std::uint64_t count) = 0;
    virtual ResultVoid step_timestamp_group() = 0;

    [[nodiscard]] virtual EventEligibility poll_next() = 0;
    virtual ResultEligibility advance_if_eligible() = 0;

    [[nodiscard]] virtual std::int64_t current_simulation_time() const noexcept = 0;
    [[nodiscard]] virtual ReplayClockState state() const = 0;
};

} // namespace lob::replay::clock
