#include "replay/clock/fake_wall_clock_provider.hpp"

namespace lob::replay::clock {

FakeWallClockProvider::FakeWallClockProvider(TimePoint initial_time)
    : now_(initial_time) {}

IWallClockProvider::TimePoint FakeWallClockProvider::steady_now() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return now_;
}

void FakeWallClockProvider::advance_by(Duration delta) {
    std::lock_guard<std::mutex> lock(mutex_);
    now_ += delta;
}

void FakeWallClockProvider::advance_by(std::int64_t delta_ns) {
    advance_by(Duration{delta_ns});
}

void FakeWallClockProvider::set_now(TimePoint tp) {
    std::lock_guard<std::mutex> lock(mutex_);
    now_ = tp;
}

} // namespace lob::replay::clock
