#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include <benchmark/benchmark.h>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/window/replay_window_controller.hpp"

namespace {

using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::event_normalization::NormalizedMarketEvent;
using lob::replay::window::BoundedSelectionConfig;
using lob::replay::window::FilterMode;
using lob::replay::window::IntervalMode;
using lob::replay::window::ReplayWindowConfiguration;
using lob::replay::window::ReplayWindowController;
using lob::replay::window::TimeWindow;
using lob::replay::window::TimestampField;

std::vector<NormalizedMarketEvent> generate_events(std::size_t count) {
    std::vector<NormalizedMarketEvent> events;
    events.reserve(count);
    const char* instruments[] = {"AAPL", "MSFT", "GOOG", "AMZN"};
    const CanonicalEventType types[] = {
        CanonicalEventType::AddOrder,
        CanonicalEventType::ModifyOrder,
        CanonicalEventType::CancelOrder,
        CanonicalEventType::Trade
    };
    for (std::size_t i = 0; i < count; ++i) {
        NormalizedMarketEvent ev;
        ev.event_id = "ev-" + std::to_string(i);
        ev.source.source_id = "ITCH";
        ev.instrument_id = instruments[i % 4];
        ev.event_type = types[i % 4];
        ev.timestamps.exchange_timestamp.epoch_nanoseconds = 1'000'000'000LL + static_cast<std::int64_t>(i) * 1000LL;
        ev.timestamps.exchange_timestamp.valid = true;
        ev.sequence.sequence_number = i + 1;
        events.push_back(std::move(ev));
    }
    return events;
}

void BM_ReplayWindow_TimestampFilter(benchmark::State& state) {
    const auto n = static_cast<std::size_t>(state.range(0));
    auto events = generate_events(n);
    ReplayWindowConfiguration cfg;
    cfg.timestamp_field = TimestampField::Exchange;
    cfg.replay_start_ns = 1'000'000'000LL + static_cast<std::int64_t>(n / 4) * 1000LL;
    cfg.replay_end_ns = 1'000'000'000LL + static_cast<std::int64_t>(3 * n / 4) * 1000LL;
    cfg.interval_mode = IntervalMode::ExplicitRange;
    ReplayWindowController controller;

    for (auto _ : state) {
        auto res = controller.apply(events, cfg);
        benchmark::DoNotOptimize(res.selected_events_count);
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(n));
}

void BM_ReplayWindow_InstrumentAndTypeFilter(benchmark::State& state) {
    const auto n = static_cast<std::size_t>(state.range(0));
    auto events = generate_events(n);
    ReplayWindowConfiguration cfg;
    cfg.instrument_filter_mode = FilterMode::Include;
    cfg.instrument_ids = {"AAPL", "MSFT"};
    cfg.event_type_filter_mode = FilterMode::Include;
    cfg.event_types = {CanonicalEventType::AddOrder, CanonicalEventType::Trade};
    cfg.interval_mode = IntervalMode::DatasetRange;
    ReplayWindowController controller;

    for (auto _ : state) {
        auto res = controller.apply(events, cfg);
        benchmark::DoNotOptimize(res.selected_events_count);
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(n));
}

void BM_ReplayWindow_MultiWindowAndBounded(benchmark::State& state) {
    const auto n = static_cast<std::size_t>(state.range(0));
    auto events = generate_events(n);
    ReplayWindowConfiguration cfg;
    cfg.interval_mode = IntervalMode::CustomWindows;
    cfg.custom_windows = {
        TimeWindow{1'000'000'000LL, 1'000'000'000LL + static_cast<std::int64_t>(n / 3) * 1000LL, true, true, "w1"},
        TimeWindow{1'000'000'000LL + static_cast<std::int64_t>(2 * n / 3) * 1000LL,
                   1'000'000'000LL + static_cast<std::int64_t>(n) * 1000LL, true, true, "w2"}
    };
    BoundedSelectionConfig bounds;
    bounds.max_events = n / 2;
    ReplayWindowController controller;

    for (auto _ : state) {
        auto res = controller.apply(events, cfg, bounds);
        benchmark::DoNotOptimize(res.selected_events_count);
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(n));
}

BENCHMARK(BM_ReplayWindow_TimestampFilter)->Arg(10000)->Arg(100000)->Arg(1000000);
BENCHMARK(BM_ReplayWindow_InstrumentAndTypeFilter)->Arg(10000)->Arg(100000)->Arg(1000000);
BENCHMARK(BM_ReplayWindow_MultiWindowAndBounded)->Arg(10000)->Arg(100000)->Arg(1000000);

} // namespace

BENCHMARK_MAIN();
