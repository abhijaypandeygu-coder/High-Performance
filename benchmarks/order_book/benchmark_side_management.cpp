#include <benchmark/benchmark.h>
#include <cstdint>
#include <vector>

#include "order_book/sides/ask_side.hpp"
#include "order_book/sides/bid_side.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;

static void BM_BidSide_Insert(benchmark::State& state) {
    const auto n = static_cast<PriceTick>(state.range(0));
    for (auto _ : state) {
        BidSide bids;
        for (PriceTick i = 0; i < n; ++i) {
            benchmark::DoNotOptimize(bids.insert_level(i * 10));
        }
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * n);
}
BENCHMARK(BM_BidSide_Insert)->Arg(100)->Arg(1000)->Arg(10000)->Arg(100000);

static void BM_AskSide_Insert(benchmark::State& state) {
    const auto n = static_cast<PriceTick>(state.range(0));
    for (auto _ : state) {
        AskSide asks;
        for (PriceTick i = 0; i < n; ++i) {
            benchmark::DoNotOptimize(asks.insert_level(i * 10));
        }
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * n);
}
BENCHMARK(BM_AskSide_Insert)->Arg(100)->Arg(1000)->Arg(10000)->Arg(100000);

static void BM_BidSide_Lookup(benchmark::State& state) {
    const auto n = static_cast<PriceTick>(state.range(0));
    BidSide bids;
    for (PriceTick i = 0; i < n; ++i) {
        bids.insert_level(i * 10);
    }
    PriceTick idx = 0;
    for (auto _ : state) {
        benchmark::DoNotOptimize(bids.contains((idx % n) * 10));
        ++idx;
    }
    state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_BidSide_Lookup)->Arg(100)->Arg(1000)->Arg(10000)->Arg(100000);

static void BM_BestBid_BestAsk(benchmark::State& state) {
    const auto n = static_cast<PriceTick>(state.range(0));
    BidSide bids;
    AskSide asks;
    for (PriceTick i = 0; i < n; ++i) {
        bids.insert_level(i * 10);
        asks.insert_level(1000000 + i * 10);
    }
    for (auto _ : state) {
        benchmark::DoNotOptimize(bids.best_bid());
        benchmark::DoNotOptimize(asks.best_ask());
    }
    state.SetItemsProcessed(state.iterations() * 2);
}
BENCHMARK(BM_BestBid_BestAsk)->Arg(100)->Arg(1000)->Arg(10000)->Arg(100000);

static void BM_BidSide_Traversal(benchmark::State& state) {
    const auto n = static_cast<PriceTick>(state.range(0));
    BidSide bids;
    for (PriceTick i = 0; i < n; ++i) {
        bids.insert_level(i * 10);
    }
    for (auto _ : state) {
        PriceTick sum = 0;
        for (const auto& [price, _] : bids) {
            sum += price;
        }
        benchmark::DoNotOptimize(sum);
    }
    state.SetItemsProcessed(state.iterations() * n);
}
BENCHMARK(BM_BidSide_Traversal)->Arg(100)->Arg(1000)->Arg(10000);

BENCHMARK_MAIN();
