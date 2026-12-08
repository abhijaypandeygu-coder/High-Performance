#include <benchmark/benchmark.h>

#include "matching_engine/fill_accounting/execution_accounting_engine.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::matching_engine::fill_accounting;

static void BM_FillAccounting_MultiFill(benchmark::State& state) {
    const auto fills = static_cast<std::uint64_t>(state.range(0));
    for (auto _ : state) {
        ExecutionAccountingEngine acc;
        acc.register_parent_order(1, fills * 10);
        acc.register_order(2, fills * 10, 1);
        for (std::uint64_t i = 1; i <= fills; ++i) {
            benchmark::DoNotOptimize(acc.apply_fill(
                {i, i, 2, 100 + i, 1, "INST", BookSide::Bid, 1000, 10, static_cast<std::int64_t>(i)}));
        }
    }
    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(fills));
}
BENCHMARK(BM_FillAccounting_MultiFill)->Arg(10)->Arg(100)->Arg(1000);

static void BM_FillAccounting_DuplicateCheck(benchmark::State& state) {
    ExecutionAccountingEngine acc;
    acc.register_order(1, 1000);
    acc.apply_fill({1, 1, 1, 2, std::nullopt, "INST", BookSide::Bid, 100, 10, 1});
    for (auto _ : state) {
        benchmark::DoNotOptimize(acc.is_fill_applied(1));
    }
    state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_FillAccounting_DuplicateCheck);

BENCHMARK_MAIN();
