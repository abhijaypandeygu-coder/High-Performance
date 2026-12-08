#include "replay/clock/fake_wall_clock_provider.hpp"
#include "replay/clock/replay_pacer.hpp"
#include "replay/clock/replay_speed_controller.hpp"
#include "replay/clock/simulation_time_manager.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>

namespace lob::replay::clock {
namespace {

TEST(SimulationTimeManagerTest, EventTimeFollowingHandlesIdenticalAndGaps) {
    SimulationTimeManager mgr(
        SimulationTimePolicy::EventTimeFollowing,
        MissingTimestampPolicy::Reject,
        TimestampRegressionPolicy::Fail);

    EXPECT_FALSE(mgr.is_initialized());

    auto u1 = mgr.observe_event_timestamp(1'000);
    ASSERT_TRUE(u1.ok());
    EXPECT_TRUE(u1.value().initialized_on_this_event);
    EXPECT_EQ(mgr.current_time_ns(), 1'000);

    // Identical timestamp
    auto u2 = mgr.observe_event_timestamp(1'000);
    ASSERT_TRUE(u2.ok());
    EXPECT_FALSE(u2.value().initialized_on_this_event);
    EXPECT_EQ(mgr.current_time_ns(), 1'000);

    // Large forward gap
    auto u3 = mgr.observe_event_timestamp(5'000'000'000LL);
    ASSERT_TRUE(u3.ok());
    EXPECT_EQ(mgr.current_time_ns(), 5'000'000'000LL);
}

TEST(SimulationTimeManagerTest, ExplicitInitializationRequiresInitialize) {
    SimulationTimeManager mgr(
        SimulationTimePolicy::ExplicitInitialization,
        MissingTimestampPolicy::Reject,
        TimestampRegressionPolicy::Fail);

    auto fail_init = mgr.initialize(std::nullopt);
    EXPECT_FALSE(fail_init.ok());

    auto fail_obs = mgr.observe_event_timestamp(100);
    EXPECT_FALSE(fail_obs.ok());

    ASSERT_TRUE(mgr.initialize(50).ok());
    EXPECT_TRUE(mgr.is_initialized());
    EXPECT_EQ(mgr.current_time_ns(), 50);

    auto ok_obs = mgr.observe_event_timestamp(100);
    ASSERT_TRUE(ok_obs.ok());
    EXPECT_EQ(mgr.current_time_ns(), 100);
}

TEST(SimulationTimeManagerTest, ControlledManualDoesNotAutoAdvance) {
    SimulationTimeManager mgr(
        SimulationTimePolicy::ControlledManual,
        MissingTimestampPolicy::Reject,
        TimestampRegressionPolicy::Fail);

    ASSERT_TRUE(mgr.initialize(1'000).ok());
    auto obs = mgr.observe_event_timestamp(2'000);
    ASSERT_TRUE(obs.ok());
    EXPECT_EQ(obs.value().effective_timestamp_ns, 2'000);
    EXPECT_EQ(mgr.current_time_ns(), 1'000);

    ASSERT_TRUE(mgr.advance_to(2'000).ok());
    EXPECT_EQ(mgr.current_time_ns(), 2'000);

    // Cannot move backward
    EXPECT_FALSE(mgr.advance_to(1'500).ok());
    EXPECT_EQ(mgr.current_time_ns(), 2'000);
}

TEST(SimulationTimeManagerTest, MissingTimestampPolicies) {
    {
        SimulationTimeManager reject_mgr(
            SimulationTimePolicy::EventTimeFollowing,
            MissingTimestampPolicy::Reject,
            TimestampRegressionPolicy::Fail);
        EXPECT_FALSE(reject_mgr.observe_event_timestamp(std::nullopt).ok());
        EXPECT_EQ(reject_mgr.missing_count(), 1U);
    }
    {
        SimulationTimeManager skip_mgr(
            SimulationTimePolicy::EventTimeFollowing,
            MissingTimestampPolicy::Skip,
            TimestampRegressionPolicy::Fail);
        ASSERT_TRUE(skip_mgr.observe_event_timestamp(100).ok());
        auto skipped = skip_mgr.observe_event_timestamp(std::nullopt);
        ASSERT_TRUE(skipped.ok());
        EXPECT_TRUE(skipped.value().skipped);
        EXPECT_TRUE(skipped.value().missing);
        EXPECT_EQ(skip_mgr.skipped_count(), 1U);
    }
    {
        SimulationTimeManager hold_mgr(
            SimulationTimePolicy::EventTimeFollowing,
            MissingTimestampPolicy::HoldLastValid,
            TimestampRegressionPolicy::Fail);
        EXPECT_FALSE(hold_mgr.observe_event_timestamp(std::nullopt).ok());
        ASSERT_TRUE(hold_mgr.observe_event_timestamp(250).ok());
        auto held = hold_mgr.observe_event_timestamp(std::nullopt);
        ASSERT_TRUE(held.ok());
        EXPECT_EQ(held.value().effective_timestamp_ns, 250);
    }
    {
        SimulationTimeManager fallback_mgr(
            SimulationTimePolicy::EventTimeFollowing,
            MissingTimestampPolicy::Fallback,
            TimestampRegressionPolicy::Fail,
            999);
        auto fb = fallback_mgr.observe_event_timestamp(std::nullopt);
        ASSERT_TRUE(fb.ok());
        EXPECT_EQ(fb.value().effective_timestamp_ns, 999);
        EXPECT_EQ(fallback_mgr.current_time_ns(), 999);
    }
}

TEST(SimulationTimeManagerTest, RegressionPoliciesNeverMoveBackwardSilently) {
    {
        SimulationTimeManager fail_mgr(
            SimulationTimePolicy::EventTimeFollowing,
            MissingTimestampPolicy::Reject,
            TimestampRegressionPolicy::Fail);
        ASSERT_TRUE(fail_mgr.observe_event_timestamp(500).ok());
        EXPECT_FALSE(fail_mgr.observe_event_timestamp(400).ok());
        EXPECT_EQ(fail_mgr.current_time_ns(), 500);
        EXPECT_EQ(fail_mgr.regression_count(), 1U);
    }
    {
        SimulationTimeManager hold_mgr(
            SimulationTimePolicy::EventTimeFollowing,
            MissingTimestampPolicy::Reject,
            TimestampRegressionPolicy::HoldLastValid);
        ASSERT_TRUE(hold_mgr.observe_event_timestamp(500).ok());
        auto u = hold_mgr.observe_event_timestamp(400);
        ASSERT_TRUE(u.ok());
        EXPECT_TRUE(u.value().regressed);
        EXPECT_EQ(u.value().effective_timestamp_ns, 500);
        EXPECT_EQ(hold_mgr.current_time_ns(), 500);
    }
    {
        SimulationTimeManager warn_mgr(
            SimulationTimePolicy::EventTimeFollowing,
            MissingTimestampPolicy::Reject,
            TimestampRegressionPolicy::WarnAndContinue);
        ASSERT_TRUE(warn_mgr.observe_event_timestamp(500).ok());
        auto u = warn_mgr.observe_event_timestamp(400);
        ASSERT_TRUE(u.ok());
        EXPECT_TRUE(u.value().regressed);
        EXPECT_EQ(warn_mgr.current_time_ns(), 500);
        EXPECT_FALSE(u.value().note.empty());
    }
}

TEST(ReplaySpeedControllerTest, ValidatesBoundsAndRecordsHistory) {
    ReplaySpeedController ctrl(ReplaySpeed{1, 1}, SpeedBounds{ReplaySpeed{1, 100}, ReplaySpeed{1000, 1}});

    EXPECT_FALSE(ctrl.set_speed(ReplaySpeed{0, 1}).ok());
    EXPECT_FALSE(ctrl.set_speed(ReplaySpeed{1, 0}).ok());
    EXPECT_FALSE(ctrl.set_speed_signed(-2, 1).ok());
    EXPECT_FALSE(ctrl.set_speed(ReplaySpeed{1, 1000}).ok());
    EXPECT_FALSE(ctrl.set_speed(ReplaySpeed{1001, 1}).ok());

    auto s2 = ctrl.set_speed(ReplaySpeed{2, 1}, std::chrono::steady_clock::time_point{}, "double");
    ASSERT_TRUE(s2.ok());
    EXPECT_EQ(ctrl.current_speed(), (ReplaySpeed{2, 1}));

    auto s_half = ctrl.set_speed(ReplaySpeed{1, 2}, std::chrono::steady_clock::time_point{}, "half");
    ASSERT_TRUE(s_half.ok());
    EXPECT_EQ(ctrl.current_speed(), (ReplaySpeed{1, 2}));

    ASSERT_EQ(ctrl.history().size(), 2U);
    EXPECT_EQ(ctrl.history()[0].previous_speed, (ReplaySpeed{1, 1}));
    EXPECT_EQ(ctrl.history()[0].new_speed, (ReplaySpeed{2, 1}));
    EXPECT_EQ(ctrl.history()[0].reason, "double");
    EXPECT_EQ(ctrl.history()[1].new_speed, (ReplaySpeed{1, 2}));
}

TEST(ReplayPacerTest, SpeedModes1x2xHalf100xAndMaxThroughput) {
    FakeWallClockProvider clock;
    ReplayPacer pacer;
    pacer.reanchor(1'000'000, clock.steady_now());

    // 1x: +1,000,000 ns sim .value(). +1,000,000 ns wall
    auto d1 = pacer.evaluate(2'000'000, ReplaySpeed{1, 1}, ReplayMode::RealTime, clock.steady_now());
    EXPECT_FALSE(d1.is_due);
    EXPECT_EQ(d1.wait_ns, 1'000'000);

    // 2x: +1,000,000 ns sim .value(). +500,000 ns wall
    auto d2 = pacer.evaluate(2'000'000, ReplaySpeed{2, 1}, ReplayMode::Accelerated, clock.steady_now());
    EXPECT_FALSE(d2.is_due);
    EXPECT_EQ(d2.wait_ns, 500'000);

    // 0.5x: +1,000,000 ns sim .value(). +2,000,000 ns wall
    auto d_half = pacer.evaluate(2'000'000, ReplaySpeed{1, 2}, ReplayMode::SlowMotion, clock.steady_now());
    EXPECT_FALSE(d_half.is_due);
    EXPECT_EQ(d_half.wait_ns, 2'000'000);

    // 100x: +1,000,000 ns sim .value(). +10,000 ns wall
    auto d100 = pacer.evaluate(2'000'000, ReplaySpeed{100, 1}, ReplayMode::Accelerated, clock.steady_now());
    EXPECT_FALSE(d100.is_due);
    EXPECT_EQ(d100.wait_ns, 10'000);

    // MaxThroughput: immediately due
    auto d_max = pacer.evaluate(2'000'000, ReplaySpeed{1, 10}, ReplayMode::MaxThroughput, clock.steady_now());
    EXPECT_TRUE(d_max.is_due);
    EXPECT_TRUE(d_max.max_throughput);
    EXPECT_EQ(d_max.wait_ns, 0);
}

TEST(ReplayPacerTest, DriftPreventionAndOverdueAndReanchor) {
    FakeWallClockProvider clock;
    ReplayPacer pacer;
    pacer.reanchor(0, clock.steady_now());

    // 10,000 events at 3x speed (333.333... ns per 1,000 ns sim step)
    // Anchor-based rational calculation must have zero cumulative drift at event 10,000:
    // 10,000 * 1,000 = 10,000,000 ns sim .value(). 3,333,333 ns wall (exact integer division).
    const std::int64_t final_sim = 10'000LL * 1'000LL;
    clock.advance_by(3'333'333LL);
    auto due = pacer.evaluate(final_sim, ReplaySpeed{3, 1}, ReplayMode::Accelerated, clock.steady_now());
    EXPECT_TRUE(due.is_due);
    EXPECT_EQ(due.lateness_ns, 0);

    // Overdue handling
    clock.advance_by(250);
    auto overdue = pacer.evaluate(final_sim, ReplaySpeed{3, 1}, ReplayMode::Accelerated, clock.steady_now());
    EXPECT_TRUE(overdue.is_due);
    EXPECT_EQ(overdue.wait_ns, 0);
    EXPECT_EQ(overdue.lateness_ns, 250);

    // Re-anchoring on speed change / resume resets anchor to current wall_now
    pacer.reanchor(final_sim, clock.steady_now());
    auto next = pacer.evaluate(final_sim + 1'000, ReplaySpeed{1, 1}, ReplayMode::RealTime, clock.steady_now());
    EXPECT_FALSE(next.is_due);
    EXPECT_EQ(next.wait_ns, 1'000);
}

TEST(ReplayPacerTest, OverflowSafe128BitRationalCalculation) {
    FakeWallClockProvider clock;
    ReplayPacer pacer;
    pacer.reanchor(0, clock.steady_now());

    // sim_delta = 1e14 ns (~27.7 hours), speed = 1/100000 .value(). product = 1e19 > uint64_t::max (~1.84e19)
    // Using 128-bit arithmetic: (1e15 * 100000) / 100000 = 1e15 ns without overflow.
    const std::int64_t sim_delta = 1'000'000'000'000'000LL;
    auto d = pacer.evaluate(
        sim_delta,
        ReplaySpeed{100'000, 100'000},
        ReplayMode::RealTime,
        clock.steady_now());
    EXPECT_FALSE(d.is_due);
    EXPECT_EQ(d.wait_ns, sim_delta);
}

} // namespace
} // namespace lob::replay::clock
