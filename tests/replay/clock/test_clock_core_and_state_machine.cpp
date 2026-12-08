#include "replay/clock/fake_wall_clock_provider.hpp"
#include "replay/clock/replay_clock_config.hpp"
#include "replay/clock/replay_clock_state.hpp"
#include "replay/clock/replay_clock_state_machine.hpp"
#include "replay/clock/wall_clock_provider.hpp"

#include <gtest/gtest.h>

#include <chrono>

namespace lob::replay::clock::testing {

TEST(FakeWallClockProviderTest, DeterministicAdvanceAndSetNow) {
    const auto t0 = IWallClockProvider::TimePoint{IWallClockProvider::Duration{1'000'000}};
    FakeWallClockProvider clock(t0);
    EXPECT_EQ(clock.steady_now(), t0);

    clock.advance_by(500'000);
    EXPECT_EQ(clock.steady_now(), t0 + std::chrono::nanoseconds{500'000});

    clock.advance_by(std::chrono::nanoseconds{250'000});
    EXPECT_EQ(clock.steady_now(), t0 + std::chrono::nanoseconds{750'000});

    const auto t1 = IWallClockProvider::TimePoint{IWallClockProvider::Duration{9'000'000}};
    clock.set_now(t1);
    EXPECT_EQ(clock.steady_now(), t1);
}

TEST(ReplayClockConfigTest, ValidRealTimeAndFingerprintDeterminism) {
    const std::string json = R"({
        "mode": "RealTime",
        "speed": {"numerator": 1, "denominator": 1},
        "simulation_time_policy": "EventTimeFollowing",
        "missing_timestamp_policy": "Reject",
        "regression_policy": "Fail",
        "max_pacing_sleep_ns": 1000000000,
        "spin_threshold_ns": 50000,
        "start_paused": false
    })";

    auto res1 = ReplayClockConfigLoader::load_from_json_string(json);
    ASSERT_TRUE(res1.ok());
    EXPECT_EQ(res1.value().mode, ReplayMode::RealTime);
    EXPECT_EQ(res1.value().speed.numerator, 1U);
    EXPECT_EQ(res1.value().speed.denominator, 1U);
    EXPECT_FALSE(res1.value().fingerprint_sha256.empty());

    auto res2 = ReplayClockConfigLoader::load_from_json_string(json);
    ASSERT_TRUE(res2.ok());
    EXPECT_EQ(res1.value().fingerprint_sha256, res2.value().fingerprint_sha256);
}

TEST(ReplayClockConfigTest, RejectsInvalidSpeedAndModeMismatches) {
    // Zero denominator
    ReplayClockConfiguration zero_denom;
    zero_denom.speed = ReplaySpeed{1, 0};
    EXPECT_FALSE(ReplayClockConfigLoader::validate(zero_denom).ok());

    // RealTime with 2x speed
    ReplayClockConfiguration rt_2x;
    rt_2x.mode = ReplayMode::RealTime;
    rt_2x.speed = ReplaySpeed{2, 1};
    EXPECT_FALSE(ReplayClockConfigLoader::validate(rt_2x).ok());

    // Accelerated with 1x speed
    ReplayClockConfiguration accel_1x;
    accel_1x.mode = ReplayMode::Accelerated;
    accel_1x.speed = ReplaySpeed{1, 1};
    EXPECT_FALSE(ReplayClockConfigLoader::validate(accel_1x).ok());

    // SlowMotion with 2x speed
    ReplayClockConfiguration slow_2x;
    slow_2x.mode = ReplayMode::SlowMotion;
    slow_2x.speed = ReplaySpeed{2, 1};
    EXPECT_FALSE(ReplayClockConfigLoader::validate(slow_2x).ok());

    // ExplicitInitialization without initial_simulation_time_ns
    ReplayClockConfiguration explicit_missing;
    explicit_missing.simulation_time_policy = SimulationTimePolicy::ExplicitInitialization;
    EXPECT_FALSE(ReplayClockConfigLoader::validate(explicit_missing).ok());

    // Zero max_pacing_sleep_ns
    ReplayClockConfiguration zero_sleep;
    zero_sleep.max_pacing_sleep_ns = 0;
    EXPECT_FALSE(ReplayClockConfigLoader::validate(zero_sleep).ok());
}

TEST(ReplayClockStateMachineTest, ValidTransitionsAndHistory) {
    ReplayClockStateMachine sm;
    EXPECT_EQ(sm.current_state(), ReplayClockState::Initialized);

    ASSERT_TRUE(sm.mark_ready("init_done").ok());
    EXPECT_EQ(sm.current_state(), ReplayClockState::Ready);

    ASSERT_TRUE(sm.start("begin").ok());
    EXPECT_EQ(sm.current_state(), ReplayClockState::Running);

    ASSERT_TRUE(sm.pause("user_pause").ok());
    EXPECT_EQ(sm.current_state(), ReplayClockState::Paused);

    // Idempotent pause
    ASSERT_TRUE(sm.pause("user_pause_again").ok());
    EXPECT_EQ(sm.current_state(), ReplayClockState::Paused);

    ASSERT_TRUE(sm.request_step("step_1").ok());
    EXPECT_EQ(sm.current_state(), ReplayClockState::StepPending);

    ASSERT_TRUE(sm.complete_step("step_1_done").ok());
    EXPECT_EQ(sm.current_state(), ReplayClockState::Paused);

    ASSERT_TRUE(sm.resume("resume_run").ok());
    EXPECT_EQ(sm.current_state(), ReplayClockState::Running);

    // Idempotent resume
    ASSERT_TRUE(sm.resume("resume_again").ok());
    EXPECT_EQ(sm.current_state(), ReplayClockState::Running);

    ASSERT_TRUE(sm.complete("eof").ok());
    EXPECT_EQ(sm.current_state(), ReplayClockState::Completed);

    ASSERT_TRUE(sm.stop("shutdown").ok());
    EXPECT_EQ(sm.current_state(), ReplayClockState::Stopped);

    const auto hist = sm.history();
    ASSERT_EQ(hist.size(), 8U);
    EXPECT_EQ(hist.front().from, ReplayClockState::Initialized);
    EXPECT_EQ(hist.front().to, ReplayClockState::Ready);
    EXPECT_EQ(hist.back().from, ReplayClockState::Completed);
    EXPECT_EQ(hist.back().to, ReplayClockState::Stopped);
}

TEST(ReplayClockStateMachineTest, RejectsInvalidTransitions) {
    ReplayClockStateMachine sm;
    EXPECT_FALSE(sm.start().ok());
    EXPECT_FALSE(sm.pause().ok());
    EXPECT_FALSE(sm.complete_step().ok());
    EXPECT_EQ(sm.current_state(), ReplayClockState::Initialized);
    EXPECT_TRUE(sm.history().empty());
}

} // namespace lob::replay::clock::testing
