#pragma once

#include "replay/clock/wall_clock_provider.hpp"

#include <chrono>
#include <cstdint>
#include <mutex>

namespace lob::replay::clock {

class FakeWallClockProvider final : public IWallClockProvider {
public:
    explicit FakeWallClockProvider(TimePoint initial_time = TimePoint{Duration{0}});
    ~FakeWallClockProvider() override = default;

    [[nodiscard]] TimePoint steady_now() const override;

    void advance_by(Duration delta);
    void advance_by(std::int64_t delta_ns);
    void set_now(TimePoint tp);

private:
    mutable std::mutex mutex_;
    TimePoint now_;
};

} // namespace lob::replay::clock
