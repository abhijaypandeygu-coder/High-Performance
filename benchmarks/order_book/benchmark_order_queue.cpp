#include <benchmark/benchmark.h>
#include <vector>

#include "order_book/queues/order_queue_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;

static void BM_OrderQueue_InsertAndRemove(benchmark::State& state) {
    const auto n = static_cast<OrderId>(state.range(0));
    for (auto _ : state) {
        BidSide bids;
        AskSide asks;
        PriceLevelManager level_mgr(bids, asks);
        OrderQueueManager q_mgr(level_mgr);
        std::vector<OrderHandle> handles;
        handles.reserve(n);
        for (OrderId i = 1; i <= n; ++i) {
            auto r = q_mgr.insert_order({i, 10500, 100, 100, BookSide::Bid, {i, 0}});
            handles.push_back(r.handle);
        }
        for (const auto& h : handles) {
            benchmark::DoNotOptimize(q_mgr.remove_order(h));
        }
    }
    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(n) * 2);
}
BENCHMARK(BM_OrderQueue_InsertAndRemove)->Arg(100)->Arg(1000)->Arg(10000);

static void BM_OrderQueue_HeadTailLookup(benchmark::State& state) {
    const auto n = static_cast<OrderId>(state.range(0));
    BidSide bids;
    AskSide asks;
    PriceLevelManager level_mgr(bids, asks);
    OrderQueueManager q_mgr(level_mgr);
    for (OrderId i = 1; i <= n; ++i) {
        q_mgr.insert_order({i, 10500, 100, 100, BookSide::Bid, {i, 0}});
    }
    for (auto _ : state) {
        benchmark::DoNotOptimize(q_mgr.level_head(BookSide::Bid, 10500));
        benchmark::DoNotOptimize(q_mgr.level_tail(BookSide::Bid, 10500));
    }
    state.SetItemsProcessed(state.iterations() * 2);
}
BENCHMARK(BM_OrderQueue_HeadTailLookup)->Arg(100)->Arg(10000);

BENCHMARK_MAIN();
