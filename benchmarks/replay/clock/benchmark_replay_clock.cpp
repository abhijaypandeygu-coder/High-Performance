#include "replay/clock/fake_wall_clock_provider.hpp"
#include "replay/clock/replay_clock.hpp"
#include "replay/clock/replay_pacer.hpp"
#include "replay/ordering/ordering_types.hpp"

#include <benchmark/benchmark.h>

#include <chrono>
#include <cstdint>
#include <memory>

namespace {

using namespace lob::replay::clock;
using namespace lob::replay::ordering;

OrderingResult make_ordered_events(std::size_t count) {
    OrderingResult res;
    res.ordered_events.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        lob::ingestion::event_normalization::NormalizedMarketEvent ev{};
        ev.source.source_record_index = static_cast<std::uint64_t>(i + 1);
        ev.timestamps.exchange_timestamp.epoch_nanoseconds =
            1'000'000'000LL + static_cast<std::int64_t>(i) * 1'000LL;
        res.ordered_events.push_back(ev);
    }
    return res;
}

void BM_ReplayClock_MaxThroughput(benchmark::State& state) {
    const auto count = static_cast<std::size_t>(state.range(0));
    const auto ordered = make_ordered_events(count);
    auto fake_wall = std::make_shared<FakeWallClockProvider>();

    ReplayClockConfiguration cfg;
    cfg.mode = ReplayMode::MaxThroughput;

    for (auto _ : state) {
        ReplayClock clock(ordered, cfg, fake_wall);
        auto s = clock.start();
        benchmark::DoNotOptimize(s);
        while (clock.state() != ReplayClockState::Completed) {
            auto adv = clock.advance_if_eligible();
            benchmark::DoNotOptimize(adv);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(count));
}

void BM_ReplayClock_StepEvents(benchmark::State& state) {
    const auto count = static_cast<std::size_t>(state.range(0));
    const auto ordered = make_ordered_events(count);
    auto fake_wall = std::make_shared<FakeWallClockProvider>();

    ReplayClockConfiguration cfg;
    cfg.mode = ReplayMode::Step;

    for (auto _ : state) {
        ReplayClock clock(ordered, cfg, fake_wall);
        auto s = clock.start();
        benchmark::DoNotOptimize(s);
        auto st = clock.step_events(static_cast<std::uint64_t>(count));
        benchmark::DoNotOptimize(st);
        while (clock.state() != ReplayClockState::Completed) {
            auto adv = clock.advance_if_eligible();
            benchmark::DoNotOptimize(adv);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(count));
}

void BM_ReplayPacer_DeadlineCalculation(benchmark::State& state) {
    const auto count = static_cast<std::size_t>(state.range(0));
    const auto wall_anchor = std::chrono::steady_clock::time_point{std::chrono::nanoseconds{1'000'000'000LL}};
    ReplayPacer pacer;
    pacer.reanchor(1'000'000'000LL, wall_anchor);
    const ReplaySpeed speed{2, 1};

    for (auto _ : state) {
        for (std::size_t i = 0; i < count; ++i) {
            const auto sim_ts = 1'000'000'000LL + static_cast<std::int64_t>(i) * 1'000LL;
            const auto wall_now = wall_anchor + std::chrono::nanoseconds{static_cast<std::int64_t>(i) * 500LL};
            auto dec = pacer.evaluate(sim_ts, speed, ReplayMode::Accelerated, wall_now);
            benchmark::DoNotOptimize(dec);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(count));
}

BENCHMARK(BM_ReplayClock_MaxThroughput)->Arg(10'000)->Arg(100'000);
BENCHMARK(BM_ReplayClock_StepEvents)->Arg(10'000)->Arg(100'000);
BENCHMARK(BM_ReplayPacer_DeadlineCalculation)->Arg(10'000)->Arg(100'000);

} // namespace

BENCHMARK_MAIN();
