#pragma once

#include <chrono>

namespace lob::replay::clock {

class IWallClockProvider {
public:
    using TimePoint = std::chrono::steady_clock::time_point;
    using Duration = std::chrono::nanoseconds;

    virtual ~IWallClockProvider() = default;

    [[nodiscard]] virtual TimePoint steady_now() const = 0;
};

class SteadyWallClockProvider final : public IWallClockProvider {
public:
    SteadyWallClockProvider() = default;
    ~SteadyWallClockProvider() override = default;

    [[nodiscard]] TimePoint steady_now() const override;
};

} // namespace lob::replay::clock
