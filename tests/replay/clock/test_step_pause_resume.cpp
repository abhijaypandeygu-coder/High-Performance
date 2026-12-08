#include "replay/clock/fake_wall_clock_provider.hpp"
#include "replay/clock/replay_clock.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <vector>

namespace lob::replay::clock::test {
namespace {

lob::replay::ordering::OrderingResult make_ordering_result(
    const std::vector<std::int64_t>& timestamps_ns) {
    lob::replay::ordering::OrderingResult result;
    result.ok = true;
    for (std::size_t i = 0; i < timestamps_ns.size(); ++i) {
        lob::ingestion::event_normalization::NormalizedMarketEvent ev;
        ev.timestamps.exchange_timestamp.epoch_nanoseconds = timestamps_ns[i];
        result.ordered_events.push_back(ev);
    }
    return result;
}

TEST(ReplayClockStepPauseResumeTest, StepOneAdvancesSingleEventAndPauses) {
    auto wall = std::make_shared<FakeWallClockProvider>();
    const auto ordering = make_ordering_result({1000, 2000, 3000});

    ReplayClockConfiguration cfg;
    cfg.mode = ReplayMode::Step;
    ReplayClock clock(ordering, cfg, wall);

    ASSERT_TRUE(clock.start().ok());
    EXPECT_EQ(clock.state(), ReplayClockState::Paused);
    EXPECT_FALSE(clock.poll_next().eligible);

    ASSERT_TRUE(clock.step_one().ok());
    EXPECT_EQ(clock.state(), ReplayClockState::StepPending);

    auto elig1 = clock.advance_if_eligible();
    ASSERT_TRUE(elig1.ok());
    EXPECT_TRUE(elig1.value().eligible);
    EXPECT_TRUE(elig1.value().is_step_triggered);
    EXPECT_EQ(elig1.value().next_ordinal, 0U);
    EXPECT_EQ(clock.current_simulation_time(), 1000);
    EXPECT_EQ(clock.state(), ReplayClockState::Paused);

    // Next poll while paused is not eligible
    EXPECT_FALSE(clock.poll_next().eligible);
}

TEST(ReplayClockStepPauseResumeTest, StepEventsAdvancesExactCount) {
    auto wall = std::make_shared<FakeWallClockProvider>();
    const auto ordering = make_ordering_result({1000, 2000, 3000, 4000});

    ReplayClockConfiguration cfg;
    cfg.start_paused = true;
    ReplayClock clock(ordering, cfg, wall);

    ASSERT_TRUE(clock.start().ok());
    ASSERT_TRUE(clock.step_events(2).ok());
    EXPECT_EQ(clock.state(), ReplayClockState::StepPending);

    auto e0 = clock.advance_if_eligible();
    ASSERT_TRUE(e0.ok());
    EXPECT_TRUE(e0.value().eligible);
    EXPECT_EQ(clock.state(), ReplayClockState::StepPending);

    auto e1 = clock.advance_if_eligible();
    ASSERT_TRUE(e1.ok());
    EXPECT_TRUE(e1.value().eligible);
    EXPECT_EQ(clock.current_simulation_time(), 2000);
    EXPECT_EQ(clock.next_ordinal(), 2U);
    EXPECT_EQ(clock.state(), ReplayClockState::Paused);
}

TEST(ReplayClockStepPauseResumeTest, StepTimestampGroupConsumesAllEqualTimestamps) {
    auto wall = std::make_shared<FakeWallClockProvider>();
    const auto ordering = make_ordering_result({1000, 1000, 1000, 2000});

    ReplayClockConfiguration cfg;
    cfg.mode = ReplayMode::Step;
    ReplayClock clock(ordering, cfg, wall);

    ASSERT_TRUE(clock.start().ok());
    ASSERT_TRUE(clock.step_timestamp_group().ok());

    for (int i = 0; i < 3; ++i) {
        auto res = clock.advance_if_eligible();
        ASSERT_TRUE(res.ok());
        EXPECT_TRUE(res.value().eligible);
    }

    EXPECT_EQ(clock.next_ordinal(), 3U);
    EXPECT_EQ(clock.current_simulation_time(), 1000);
    EXPECT_EQ(clock.state(), ReplayClockState::Paused);
    EXPECT_FALSE(clock.poll_next().eligible);
}

TEST(ReplayClockStepPauseResumeTest, PauseAndResumeDoesNotAdvanceSimTimeDuringPausedWallTime) {
    auto wall = std::make_shared<FakeWallClockProvider>();
    const auto ordering = make_ordering_result({1000, 1000 + 1'000'000, 1000 + 2'000'000});

    ReplayClockConfiguration cfg;
    cfg.mode = ReplayMode::RealTime;
    ReplayClock clock(ordering, cfg, wall);

    ASSERT_TRUE(clock.start().ok());

    // First event is due immediately
    auto e0 = clock.advance_if_eligible();
    ASSERT_TRUE(e0.ok());
    EXPECT_TRUE(e0.value().eligible);
    EXPECT_EQ(clock.current_simulation_time(), 1000);

    // Pause and advance wall clock by 10 seconds
    ASSERT_TRUE(clock.pause().ok());
    EXPECT_EQ(clock.state(), ReplayClockState::Paused);
    wall->advance_by(std::chrono::seconds(10));
    EXPECT_FALSE(clock.poll_next().eligible);
    EXPECT_EQ(clock.current_simulation_time(), 1000);

    // Resume: pacing is reanchored, so event at +1ms is NOT immediately due
    ASSERT_TRUE(clock.resume().ok());
    EXPECT_EQ(clock.state(), ReplayClockState::Running);
    EXPECT_FALSE(clock.poll_next().eligible);

    // Advance wall clock by 1ms -> now event 1 is due
    wall->advance_by(std::chrono::milliseconds(1));
    auto e1 = clock.advance_if_eligible();
    ASSERT_TRUE(e1.ok());
    EXPECT_TRUE(e1.value().eligible);
    EXPECT_EQ(clock.current_simulation_time(), 1000 + 1'000'000);

    const auto diag = clock.diagnostics_snapshot();
    EXPECT_EQ(diag.pause_count, 1U);
    EXPECT_EQ(diag.resume_count, 1U);
    EXPECT_GE(diag.total_paused_ns, 10'000'000'000LL);
}

TEST(ReplayClockStepPauseResumeTest, RuntimeSpeedChangeAffectsSubsequentPacing) {
    auto wall = std::make_shared<FakeWallClockProvider>();
    const auto ordering = make_ordering_result({0, 10'000'000});

    ReplayClockConfiguration cfg;
    cfg.mode = ReplayMode::Accelerated;
    cfg.speed = ReplaySpeed{1, 1};
    ReplayClock clock(ordering, cfg, wall);

    ASSERT_TRUE(clock.start().ok());
    ASSERT_TRUE(clock.advance_if_eligible().ok());

    // Switch to 2x speed: 10ms sim delta should take 5ms wall time
    ASSERT_TRUE(clock.set_speed(ReplaySpeed{2, 1}, "double_speed").ok());
    wall->advance_by(std::chrono::milliseconds(4));
    EXPECT_FALSE(clock.poll_next().eligible);

    wall->advance_by(std::chrono::milliseconds(1));
    auto e1 = clock.advance_if_eligible();
    ASSERT_TRUE(e1.ok());
    EXPECT_TRUE(e1.value().eligible);
    EXPECT_EQ(clock.state(), ReplayClockState::Completed);

    const auto diag = clock.diagnostics_snapshot();
    ASSERT_EQ(diag.speed_history.size(), 1U);
    EXPECT_EQ(diag.speed_history[0].new_speed, (ReplaySpeed{2, 1}));
}

TEST(ReplayClockStepPauseResumeTest, StopTransitionsToStoppedAndBlocksFurtherPolling) {
    auto wall = std::make_shared<FakeWallClockProvider>();
    const auto ordering = make_ordering_result({1000, 2000});

    ReplayClock clock(ordering, ReplayClockConfiguration{}, wall);
    ASSERT_TRUE(clock.start().ok());
    ASSERT_TRUE(clock.stop().ok());
    EXPECT_EQ(clock.state(), ReplayClockState::Stopped);
    EXPECT_FALSE(clock.poll_next().eligible);
}

} // namespace
} // namespace lob::replay::clock::test
