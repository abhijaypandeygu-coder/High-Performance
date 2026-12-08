#include <benchmark/benchmark.h>

#include "matching_engine/price_time_priority/order_priority_engine.hpp"
#include "order_book/levels/price_level_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::matching_engine::price_time_priority;

static void BM_Priority_SequenceAllocate(benchmark::State& state) {
    OrderPriorityEngine engine;
    OrderId id = 1;
    for (auto _ : state) {
        benchmark::DoNotOptimize(engine.assign_new_priority(id++));
    }
    state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_Priority_SequenceAllocate);

static void BM_Priority_SamePriceCompare(benchmark::State& state) {
    OrderPriorityEngine engine;
    PriorityKey k1{1, 100};
    PriorityKey k2{1, 200};
    for (auto _ : state) {
        benchmark::DoNotOptimize(engine.compare_same_price(1, k1, 2, k2));
    }
    state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_Priority_SamePriceCompare);

static void BM_Priority_BestPriceAndHead(benchmark::State& state) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    for (OrderId i = 1; i <= 100; ++i) {
        q_mgr.insert_order({i, 10000 + static_cast<PriceTick>(i), 10, 10, BookSide::Ask, {1, i}});
    }
    OrderPriorityEngine engine;
    for (auto _ : state) {
        benchmark::DoNotOptimize(engine.best_opposing_price(bids, asks, BookSide::Bid));
        benchmark::DoNotOptimize(engine.best_opposing_head(bids, asks, q_mgr, BookSide::Bid));
    }
    state.SetItemsProcessed(state.iterations() * 2);
}
BENCHMARK(BM_Priority_BestPriceAndHead);

BENCHMARK_MAIN();
