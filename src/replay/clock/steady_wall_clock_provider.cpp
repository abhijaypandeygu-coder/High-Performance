#include "replay/clock/wall_clock_provider.hpp"

namespace lob::replay::clock {

IWallClockProvider::TimePoint SteadyWallClockProvider::steady_now() const {
    return std::chrono::steady_clock::now();
}

} // namespace lob::replay::clock
