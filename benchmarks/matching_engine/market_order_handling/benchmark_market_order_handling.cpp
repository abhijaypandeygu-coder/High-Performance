#include <benchmark/benchmark.h>

#include "matching_engine/limit_order_matching/limit_order_matcher.hpp"
#include "matching_engine/market_order_handling/market_order_handler.hpp"
#include "order_book/levels/price_level_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::snapshot;
using namespace lob::matching_engine::limit_order_matching;
using namespace lob::matching_engine::market_order_handling;

static void BM_MarketOrder_MultiLevelSweep(benchmark::State& state) {
    const auto levels = static_cast<OrderId>(state.range(0));
    for (auto _ : state) {
        state.PauseTiming();
        BidSide bids;
        AskSide asks;
        PriceLevelManager lvl_mgr(bids, asks);
        OrderQueueManager q_mgr(lvl_mgr);
        BookStateVersionManager ver_mgr;
        LimitOrderMatcher limit_matcher;
        MarketOrderHandler mkt_handler;
        for (OrderId i = 1; i <= levels; ++i) {
            limit_matcher.match({i, "INST", BookSide::Ask, 10000 + static_cast<PriceTick>(i), 10,
                                 TimeInForce::GTC, 1, i},
                                bids, asks, q_mgr, ver_mgr);
        }
        state.ResumeTiming();
        benchmark::DoNotOptimize(mkt_handler.execute(
            {levels + 1, "INST", BookSide::Bid, levels * 10,
             RemainderDecision::CancelRemainder, levels + 1, "bench"},
            bids, asks, q_mgr, ver_mgr));
    }
    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(levels));
}
BENCHMARK(BM_MarketOrder_MultiLevelSweep)->Arg(1)->Arg(10)->Arg(100)->Arg(1000);

static void BM_MarketOrder_EmptyBook(benchmark::State& state) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    MarketOrderHandler mkt_handler;
    OrderId id = 1;
    for (auto _ : state) {
        benchmark::DoNotOptimize(mkt_handler.execute(
            {id++, "INST", BookSide::Bid, 100, RemainderDecision::CancelRemainder, id, "bench"},
            bids, asks, q_mgr, ver_mgr));
    }
    state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_MarketOrder_EmptyBook);

BENCHMARK_MAIN();
