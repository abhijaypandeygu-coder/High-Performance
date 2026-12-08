#include <benchmark/benchmark.h>

#include "matching_engine/trade_generation/trade_generator.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::matching_engine::fill_accounting;
using namespace lob::matching_engine::trade_generation;

static void BM_TradeGen_Batch(benchmark::State& state) {
    const auto n = static_cast<std::uint64_t>(state.range(0));
    for (auto _ : state) {
        InMemoryTradeEventSink sink;
        TradeGenerator gen("BENCH", &sink, true);
        for (std::uint64_t i = 1; i <= n; ++i) {
            benchmark::DoNotOptimize(gen.generate_trade(
                {i, i, 100, 200, std::nullopt, "AAPL", BookSide::Bid, 10500, 10, static_cast<std::int64_t>(i)}));
        }
    }
    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(n));
}
BENCHMARK(BM_TradeGen_Batch)->Arg(10)->Arg(100)->Arg(1000);

static void BM_TradeGen_LookupByFillId(benchmark::State& state) {
    TradeGenerator gen("BENCH", nullptr, true);
    for (std::uint64_t i = 1; i <= 1000; ++i) {
        gen.generate_trade({i, i, 100, 200, std::nullopt, "AAPL", BookSide::Bid, 10500, 10, static_cast<std::int64_t>(i)});
    }
    std::uint64_t idx = 1;
    for (auto _ : state) {
        benchmark::DoNotOptimize(gen.find_by_fill_id((idx % 1000) + 1));
        ++idx;
    }
    state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_TradeGen_LookupByFillId);

BENCHMARK_MAIN();
