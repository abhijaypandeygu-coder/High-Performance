#include <benchmark/benchmark.h>

#include "matching_engine/limit_order_matching/limit_order_matcher.hpp"
#include "order_book/levels/price_level_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::snapshot;
using namespace lob::matching_engine::limit_order_matching;

static void BM_LimitMatch_RestingInsert(benchmark::State& state) {
    const auto n = static_cast<OrderId>(state.range(0));
    for (auto _ : state) {
        BidSide bids;
        AskSide asks;
        PriceLevelManager lvl_mgr(bids, asks);
        OrderQueueManager q_mgr(lvl_mgr);
        BookStateVersionManager ver_mgr;
        LimitOrderMatcher matcher;
        for (OrderId i = 1; i <= n; ++i) {
            benchmark::DoNotOptimize(matcher.match(
                {i, "INST", BookSide::Bid, 10000 - static_cast<PriceTick>(i % 100), 10,
                 TimeInForce::GTC, 1, i},
                bids, asks, q_mgr, ver_mgr));
        }
    }
    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(n));
}
BENCHMARK(BM_LimitMatch_RestingInsert)->Arg(100)->Arg(1000)->Arg(10000);

static void BM_LimitMatch_MultiLevelSweep(benchmark::State& state) {
    const auto levels = static_cast<OrderId>(state.range(0));
    for (auto _ : state) {
        state.PauseTiming();
        BidSide bids;
        AskSide asks;
        PriceLevelManager lvl_mgr(bids, asks);
        OrderQueueManager q_mgr(lvl_mgr);
        BookStateVersionManager ver_mgr;
        LimitOrderMatcher matcher;
        for (OrderId i = 1; i <= levels; ++i) {
            matcher.match({i, "INST", BookSide::Ask, 10000 + static_cast<PriceTick>(i), 10,
                           TimeInForce::GTC, 1, i},
                          bids, asks, q_mgr, ver_mgr);
        }
        state.ResumeTiming();
        benchmark::DoNotOptimize(matcher.match(
            {levels + 1, "INST", BookSide::Bid, 10000 + static_cast<PriceTick>(levels),
             levels * 10, TimeInForce::IOC, 1, levels + 1},
            bids, asks, q_mgr, ver_mgr));
    }
    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(levels));
}
BENCHMARK(BM_LimitMatch_MultiLevelSweep)->Arg(10)->Arg(100)->Arg(1000);

BENCHMARK_MAIN();
