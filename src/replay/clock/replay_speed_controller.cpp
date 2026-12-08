#include "replay/clock/replay_speed_controller.hpp"

#include <utility>

namespace lob::replay::clock {

using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::SourceError;

namespace {

struct Uint128 {
    std::uint64_t hi{0};
    std::uint64_t lo{0};

    constexpr bool operator<(const Uint128& other) const noexcept {
        return hi < other.hi || (hi == other.hi && lo < other.lo);
    }
};

// Portable 64x64 -> 128-bit unsigned multiplication (works on MSVC, GCC, Clang).
constexpr Uint128 mul_u64(std::uint64_t a, std::uint64_t b) noexcept {
    const std::uint64_t a_lo = a & 0xFFFFFFFFULL;
    const std::uint64_t a_hi = a >> 32;
    const std::uint64_t b_lo = b & 0xFFFFFFFFULL;
    const std::uint64_t b_hi = b >> 32;

    const std::uint64_t p0 = a_lo * b_lo;
    const std::uint64_t p1 = a_lo * b_hi;
    const std::uint64_t p2 = a_hi * b_lo;
    const std::uint64_t p3 = a_hi * b_hi;

    const std::uint64_t mid = (p0 >> 32) + (p1 & 0xFFFFFFFFULL) + (p2 & 0xFFFFFFFFULL);
    const std::uint64_t lo = (p0 & 0xFFFFFFFFULL) | (mid << 32);
    const std::uint64_t hi = p3 + (p1 >> 32) + (p2 >> 32) + (mid >> 32);
    return Uint128{hi, lo};
}

constexpr int compare_rational(const ReplaySpeed& lhs, const ReplaySpeed& rhs) noexcept {
    const Uint128 left = mul_u64(lhs.numerator, rhs.denominator);
    const Uint128 right = mul_u64(rhs.numerator, lhs.denominator);
    if (left < right) {
        return -1;
    }
    if (right < left) {
        return 1;
    }
    return 0;
}

SourceError make_speed_error(std::string code, std::string message) {
    return SourceError{
        std::move(code),
        ErrorCategory::Configuration,
        ErrorSeverity::ConfigurationIntervention,
        "replay_clock",
        "ReplaySpeedController",
        std::nullopt,
        std::nullopt,
        std::move(message)};
}

} // namespace

ReplaySpeedController::ReplaySpeedController(ReplaySpeed initial_speed, SpeedBounds bounds)
    : bounds_(bounds), current_speed_(initial_speed) {}

ReplaySpeedController::ResultSpeed ReplaySpeedController::validate(ReplaySpeed speed) const {
    if (speed.numerator == 0 || speed.denominator == 0) {
        return ResultSpeed::failure(make_speed_error(
            "REPLAY_CLOCK_INVALID_SPEED",
            "ReplaySpeed numerator and denominator must both be > 0"));
    }
    if (!bounds_.min_speed.is_valid() || !bounds_.max_speed.is_valid()) {
        return ResultSpeed::failure(make_speed_error(
            "REPLAY_CLOCK_INVALID_BOUNDS",
            "SpeedBounds must have valid (> 0) min_speed and max_speed"));
    }
    if (compare_rational(speed, bounds_.min_speed) < 0) {
        return ResultSpeed::failure(make_speed_error(
            "REPLAY_CLOCK_SPEED_BELOW_MIN",
            "ReplaySpeed is below configured minimum speed"));
    }
    if (compare_rational(speed, bounds_.max_speed) > 0) {
        return ResultSpeed::failure(make_speed_error(
            "REPLAY_CLOCK_SPEED_ABOVE_MAX",
            "ReplaySpeed exceeds configured maximum speed"));
    }
    return ResultSpeed::success(speed);
}

ReplaySpeedController::ResultSpeed ReplaySpeedController::set_speed(
    ReplaySpeed new_speed,
    std::chrono::steady_clock::time_point now,
    std::string reason) {
    auto validated = validate(new_speed);
    if (!validated.ok()) {
        return ResultSpeed::failure(validated.error());
    }

    const ReplaySpeed prev = current_speed_;
    current_speed_ = new_speed;
    history_.push_back(SpeedChangeRecord{
        now,
        prev,
        new_speed,
        std::move(reason)});
    return ResultSpeed::success(current_speed_);
}

ReplaySpeedController::ResultSpeed ReplaySpeedController::set_speed_signed(
    std::int64_t numerator,
    std::int64_t denominator,
    std::chrono::steady_clock::time_point now,
    std::string reason) {
    if (numerator <= 0 || denominator <= 0) {
        return ResultSpeed::failure(make_speed_error(
            "REPLAY_CLOCK_INVALID_SPEED",
            "ReplaySpeed numerator and denominator must be strictly positive"));
    }
    return set_speed(
        ReplaySpeed{static_cast<std::uint64_t>(numerator), static_cast<std::uint64_t>(denominator)},
        now,
        std::move(reason));
}

} // namespace lob::replay::clock
