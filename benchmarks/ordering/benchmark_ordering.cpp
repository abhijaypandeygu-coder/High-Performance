#include <benchmark/benchmark.h>

#include <cstdint>
#include <string>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/ordering/ordering_config.hpp"
#include "replay/ordering/ordering_engine.hpp"
#include "replay/ordering/ordering_types.hpp"

namespace {

using lob::ingestion::event_normalization::NormalizedMarketEvent;
using lob::replay::ordering::OrderingConfiguration;
using lob::replay::ordering::OrderingEngine;
using lob::replay::ordering::OrderingMode;
using lob::replay::ordering::UnknownSourcePolicy;

std::vector<NormalizedMarketEvent> generate_events(std::size_t count) {
    std::vector<NormalizedMarketEvent> events;
    events.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        NormalizedMarketEvent ev;
        const std::size_t rev = count - 1 - i;
        ev.event_id = "ev-" + std::to_string(rev);
        ev.source.source_id = (rev % 2 == 0) ? "itch" : "ouch";
        ev.source.feed_id = "feed_a";
        ev.instrument_id = (rev % 3 == 0) ? "AAPL" : "MSFT";
        const std::int64_t exch_ns = 1'700'000'000'000'000'000LL + static_cast<std::int64_t>(rev * 100);
        ev.timestamps.exchange_timestamp.epoch_nanoseconds = exch_ns;
        ev.timestamps.exchange_timestamp.valid = true;
        ev.timestamps.receive_timestamp.epoch_nanoseconds = exch_ns + 200;
        ev.timestamps.receive_timestamp.valid = true;
        ev.timestamps.ingestion_timestamp.epoch_nanoseconds = exch_ns + 500;
        ev.timestamps.ingestion_timestamp.valid = true;
        ev.sequence.sequence_number = static_cast<std::uint64_t>(rev + 1);
        events.push_back(std::move(ev));
    }
    return events;
}

OrderingConfiguration make_bench_config(OrderingMode mode, bool validation_on) {
    OrderingConfiguration cfg;
    cfg.mode = mode;
    cfg.source_priorities = {{"itch", 1}, {"ouch", 2}};
    cfg.unknown_source_policy = UnknownSourcePolicy::AssignDefaultPriority;
    cfg.detect_timestamp_regression = validation_on;
    cfg.detect_sequence_regression = validation_on;
    cfg.detect_duplicate_sequence = validation_on;
    cfg.detect_duplicate_ordering_key = validation_on;
    return cfg;
}

void BM_Ordering(benchmark::State& state, OrderingMode mode, bool validation_on) {
    const auto count = static_cast<std::size_t>(state.range(0));
    const auto events = generate_events(count);
    const OrderingEngine engine(make_bench_config(mode, validation_on));

    for (auto _ : state) {
        auto result = engine.order(events);
        benchmark::DoNotOptimize(result.ordered_events.data());
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(count));
}

BENCHMARK_CAPTURE(BM_Ordering, SequenceFirst_ValOn, OrderingMode::SequenceFirst, true)
    ->Arg(10000)
    ->Arg(100000)
    ->Arg(1000000);

BENCHMARK_CAPTURE(BM_Ordering, SequenceFirst_ValOff, OrderingMode::SequenceFirst, false)
    ->Arg(10000)
    ->Arg(100000)
    ->Arg(1000000);

BENCHMARK_CAPTURE(BM_Ordering, TimestampFirst_ValOn, OrderingMode::TimestampFirst, true)
    ->Arg(10000)
    ->Arg(100000)
    ->Arg(1000000);

BENCHMARK_CAPTURE(BM_Ordering, Composite_ValOn, OrderingMode::Composite, true)
    ->Arg(10000)
    ->Arg(100000)
    ->Arg(1000000);

} // namespace

BENCHMARK_MAIN();
