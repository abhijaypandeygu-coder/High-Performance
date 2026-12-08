#include "replay/clock/fake_wall_clock_provider.hpp"
#include "replay/clock/replay_clock.hpp"
#include "replay/ordering/ordering_config.hpp"
#include "replay/ordering/ordering_engine.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <vector>

namespace {

using namespace lob::replay::clock;
using namespace lob::replay::ordering;
using lob::ingestion::event_normalization::NormalizedMarketEvent;

std::vector<NormalizedMarketEvent> make_sample_events() {
    std::vector<NormalizedMarketEvent> events;
    // Deliberately out of order to verify M02.01 OrderingEngine -> M02.02 ReplayClock integration
    const std::vector<std::pair<std::uint64_t, std::int64_t>> specs = {
        {3, 1'000'000'300},
        {1, 1'000'000'100},
        {4, 1'000'000'300},
        {2, 1'000'000'200},
        {5, 1'000'000'500},
    };
    for (const auto& [seq, ts] : specs) {
        NormalizedMarketEvent ev{};
        ev.event_id = "ev-" + std::to_string(seq);
        ev.source.source_id = "nasdaq_itch";
        ev.source.feed_id = "feed_a";
        ev.source.source_record_index = seq;
        ev.instrument_id = "AAPL";
        ev.timestamps.exchange_timestamp.epoch_nanoseconds = ts;
        ev.timestamps.exchange_timestamp.valid = true;
        ev.timestamps.receive_timestamp.epoch_nanoseconds = ts + 5;
        ev.timestamps.receive_timestamp.valid = true;
        ev.sequence.sequence_number = seq;
        ev.sequence.scope_id = "nasdaq_itch|AAPL";
        events.push_back(ev);
    }
    return events;
}

OrderingResult run_ordering(const std::vector<NormalizedMarketEvent>& events) {
    OrderingConfiguration cfg;
    cfg.mode = OrderingMode::TimestampFirst;
    cfg.source_priorities = {{"nasdaq_itch", 1}};
    OrderingEngine engine(cfg);
    return engine.order(events);
}

TEST(ReplayClockIntegrationTest, OrderingEngineToReplayClockPreservesOrderWithoutSkipsOrDuplicates) {
    const auto ordered = run_ordering(make_sample_events());
    ASSERT_EQ(ordered.ordered_events.size(), 5U);

    auto fake_wall = std::make_shared<FakeWallClockProvider>(
        std::chrono::steady_clock::time_point{std::chrono::nanoseconds{10'000'000'000LL}});

    ReplayClockConfiguration cfg;
    cfg.mode = ReplayMode::RealTime;
    cfg.speed = ReplaySpeed{1, 1};
    cfg.simulation_time_policy = SimulationTimePolicy::EventTimeFollowing;

    ReplayClock clock(ordered, cfg, fake_wall);
    ASSERT_TRUE(clock.start().ok());

    std::vector<std::uint64_t> dispatched_ordinals;
    std::vector<std::uint64_t> dispatched_sequences;

    while (clock.state() != ReplayClockState::Completed) {
        const auto elig = clock.poll_next();
        if (elig.eligible) {
            auto adv = clock.advance_if_eligible();
            ASSERT_TRUE(adv.ok());
            ASSERT_TRUE(adv.value().eligible);
            dispatched_ordinals.push_back(adv.value().next_ordinal);
            dispatched_sequences.push_back(
                ordered.ordered_events[adv.value().next_ordinal].source.source_record_index);
        } else {
            // Advance fake wall clock to the next deadline
            const auto now = fake_wall->steady_now();
            if (elig.wall_deadline > now) {
                fake_wall->advance_by(elig.wall_deadline - now);
            } else {
                fake_wall->advance_by(std::chrono::nanoseconds{1});
            }
        }
    }

    ASSERT_EQ(dispatched_ordinals.size(), 5U);
    EXPECT_EQ(dispatched_ordinals, (std::vector<std::uint64_t>{0, 1, 2, 3, 4}));
    EXPECT_EQ(dispatched_sequences, (std::vector<std::uint64_t>{1, 2, 3, 4, 5}));
    EXPECT_EQ(clock.next_ordinal(), 5U);
}

TEST(ReplayClockIntegrationTest, StepModePauseResumeAndSpeedChange) {
    const auto ordered = run_ordering(make_sample_events());
    auto fake_wall = std::make_shared<FakeWallClockProvider>(
        std::chrono::steady_clock::time_point{std::chrono::nanoseconds{50'000'000'000LL}});

    ReplayClockConfiguration cfg;
    cfg.mode = ReplayMode::Step;
    cfg.speed = ReplaySpeed{1, 1};

    ReplayClock clock(ordered, cfg, fake_wall);
    ASSERT_TRUE(clock.start().ok());
    EXPECT_EQ(clock.state(), ReplayClockState::Paused);

    // Step one event
    ASSERT_TRUE(clock.step_one().ok());
    auto adv1 = clock.advance_if_eligible();
    ASSERT_TRUE(adv1.ok());
    EXPECT_TRUE(adv1.value().eligible);
    EXPECT_TRUE(adv1.value().is_step_triggered);
    EXPECT_EQ(adv1.value().next_ordinal, 0U);
    EXPECT_EQ(clock.state(), ReplayClockState::Paused);

    // Pause/resume idempotency and speed change
    ASSERT_TRUE(clock.pause().ok());
    fake_wall->advance_by(std::chrono::seconds{5});
    EXPECT_EQ(clock.current_simulation_time(), 1'000'000'100LL);

    ASSERT_TRUE(clock.set_speed(ReplaySpeed{2, 1}, "double_speed").ok());
    EXPECT_EQ(clock.speed(), (ReplaySpeed{2, 1}));

    // Step remaining events via step_events
    ASSERT_TRUE(clock.step_events(4).ok());
    for (std::uint64_t expected_ord = 1; expected_ord < 5; ++expected_ord) {
        auto adv = clock.advance_if_eligible();
        ASSERT_TRUE(adv.ok());
        EXPECT_TRUE(adv.value().eligible);
        EXPECT_EQ(adv.value().next_ordinal, expected_ord);
    }
    EXPECT_EQ(clock.state(), ReplayClockState::Completed);
}

} // namespace
