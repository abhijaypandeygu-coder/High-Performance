#include <benchmark/benchmark.h>

#include "order_book/levels/price_level_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;

static void BM_PriceLevel_CreateAndDelete(benchmark::State& state) {
    const auto n = static_cast<PriceTick>(state.range(0));
    for (auto _ : state) {
        BidSide bids;
        AskSide asks;
        PriceLevelManager mgr(bids, asks);
        for (PriceTick i = 0; i < n; ++i) {
            benchmark::DoNotOptimize(mgr.create_level(BookSide::Bid, i * 10));
        }
        for (PriceTick i = 0; i < n; ++i) {
            benchmark::DoNotOptimize(mgr.delete_level(BookSide::Bid, i * 10));
        }
    }
    state.SetItemsProcessed(state.iterations() * n * 2);
}
BENCHMARK(BM_PriceLevel_CreateAndDelete)->Arg(100)->Arg(1000)->Arg(10000);

static void BM_PriceLevel_AddAndPartialFill(benchmark::State& state) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager mgr(bids, asks);
    mgr.create_level(BookSide::Bid, 10500);
    for (auto _ : state) {
        benchmark::DoNotOptimize(mgr.add_order_contribution(BookSide::Bid, 10500, 100));
        benchmark::DoNotOptimize(mgr.apply_partial_fill(BookSide::Bid, 10500, 50));
        benchmark::DoNotOptimize(mgr.remove_order_contribution(BookSide::Bid, 10500, 50, false));
    }
    state.SetItemsProcessed(state.iterations() * 3);
}
BENCHMARK(BM_PriceLevel_AddAndPartialFill);

BENCHMARK_MAIN();
