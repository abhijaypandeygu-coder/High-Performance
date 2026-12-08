#include "replay/clock/replay_pacer.hpp"

#include <algorithm>
#include <limits>

namespace lob::replay::clock {

namespace {

struct Uint128 {
    std::uint64_t hi{0};
    std::uint64_t lo{0};
};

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

// Divides 128-bit unsigned integer by 64-bit divisor, saturating at int64_t::max().
constexpr std::int64_t div_u128_by_u64_saturating(Uint128 num, std::uint64_t den) noexcept {
    if (den == 0) {
        return std::numeric_limits<std::int64_t>::max();
    }
    if (num.hi >= den) {
        return std::numeric_limits<std::int64_t>::max();
    }

    std::uint64_t rem = num.hi;
    std::uint64_t quot = 0;
    for (int i = 63; i >= 0; --i) {
        const std::uint64_t bit = (num.lo >> i) & 1ULL;
        const bool rem_overflow = (rem >> 63) != 0;
        rem = (rem << 1) | bit;
        if (rem_overflow || rem >= den) {
            rem -= den;
            quot |= (1ULL << i);
        }
    }

    constexpr std::uint64_t kMaxInt64 = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
    if (quot > kMaxInt64) {
        return std::numeric_limits<std::int64_t>::max();
    }
    return static_cast<std::int64_t>(quot);
}

std::int64_t scale_sim_delta_to_wall_ns(std::int64_t sim_delta_ns, ReplaySpeed speed) noexcept {
    if (sim_delta_ns <= 0 || !speed.is_valid()) {
        return 0;
    }
    const Uint128 scaled = mul_u64(static_cast<std::uint64_t>(sim_delta_ns), speed.denominator);
    return div_u128_by_u64_saturating(scaled, speed.numerator);
}

} // namespace

void ReplayPacer::reanchor(
    std::int64_t sim_anchor_ns,
    IWallClockProvider::TimePoint wall_anchor_tp) noexcept {
    sim_anchor_ns_ = sim_anchor_ns;
    wall_anchor_tp_ = wall_anchor_tp;
    anchored_ = true;
}

void ReplayPacer::reset() noexcept {
    anchored_ = false;
    sim_anchor_ns_ = 0;
    wall_anchor_tp_ = IWallClockProvider::TimePoint{};
}

IWallClockProvider::TimePoint ReplayPacer::compute_deadline(
    std::int64_t target_sim_time_ns,
    ReplaySpeed speed,
    ReplayMode mode) const noexcept {
    if (!anchored_ || mode == ReplayMode::MaxThroughput) {
        return wall_anchor_tp_;
    }

    const std::int64_t sim_delta_ns = target_sim_time_ns - sim_anchor_ns_;
    if (sim_delta_ns <= 0) {
        return wall_anchor_tp_;
    }

    const std::int64_t wall_delta_ns = scale_sim_delta_to_wall_ns(sim_delta_ns, speed);
    return wall_anchor_tp_ + std::chrono::nanoseconds{wall_delta_ns};
}

PacingDecision ReplayPacer::evaluate(
    std::int64_t target_sim_time_ns,
    ReplaySpeed speed,
    ReplayMode mode,
    IWallClockProvider::TimePoint wall_now) const noexcept {
    PacingDecision decision;
    if (mode == ReplayMode::MaxThroughput) {
        decision.is_due = true;
        decision.wall_deadline = wall_now;
        decision.wait_ns = 0;
        decision.lateness_ns = 0;
        decision.max_throughput = true;
        return decision;
    }

    const auto deadline = compute_deadline(target_sim_time_ns, speed, mode);
    decision.wall_deadline = deadline;

    if (wall_now >= deadline) {
        decision.is_due = true;
        decision.wait_ns = 0;
        decision.lateness_ns =
            std::chrono::duration_cast<std::chrono::nanoseconds>(wall_now - deadline).count();
    } else {
        decision.is_due = false;
        decision.wait_ns =
            std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - wall_now).count();
        decision.lateness_ns = 0;
    }
    return decision;
}

} // namespace lob::replay::clock
