#include <benchmark/benchmark.h>

#include "order_book/levels/price_level_manager.hpp"
#include "order_book/queries/order_book_queries.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queries;

static void PopulateBook(BidSide& bids, AskSide& asks, PriceLevelManager& mgr, PriceTick levels) {
    for (PriceTick i = 0; i < levels; ++i) {
        mgr.create_level(BookSide::Bid, 100000 - i * 10);
        mgr.add_order_contribution(BookSide::Bid, 100000 - i * 10, 100);
        mgr.create_level(BookSide::Ask, 100010 + i * 10);
        mgr.add_order_contribution(BookSide::Ask, 100010 + i * 10, 100);
    }
}

static void BM_Query_BestBidAskSpreadMid(benchmark::State& state) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager mgr(bids, asks);
    PopulateBook(bids, asks, mgr, static_cast<PriceTick>(state.range(0)));
    OrderBookQueries q(bids, asks);

    for (auto _ : state) {
        benchmark::DoNotOptimize(q.best_bid());
        benchmark::DoNotOptimize(q.best_ask());
        benchmark::DoNotOptimize(q.spread());
        benchmark::DoNotOptimize(q.mid_price());
    }
    state.SetItemsProcessed(state.iterations() * 4);
}
BENCHMARK(BM_Query_BestBidAskSpreadMid)->Arg(100)->Arg(1000)->Arg(10000);

static void BM_Query_TopNDepth(benchmark::State& state) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager mgr(bids, asks);
    PopulateBook(bids, asks, mgr, 1000);
    OrderBookQueries q(bids, asks);
    const auto n = static_cast<std::size_t>(state.range(0));

    for (auto _ : state) {
        benchmark::DoNotOptimize(q.top_n_depth(n, DepthSide::Both));
    }
    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(n) * 2);
}
BENCHMARK(BM_Query_TopNDepth)->Arg(5)->Arg(10)->Arg(20)->Arg(50);

static void BM_Query_TotalVisibleBidQty(benchmark::State& state) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager mgr(bids, asks);
    const auto levels = static_cast<PriceTick>(state.range(0));
    PopulateBook(bids, asks, mgr, levels);
    OrderBookQueries q(bids, asks);

    for (auto _ : state) {
        benchmark::DoNotOptimize(q.total_visible_bid_quantity());
    }
    state.SetItemsProcessed(state.iterations() * levels);
}
BENCHMARK(BM_Query_TotalVisibleBidQty)->Arg(100)->Arg(1000)->Arg(10000);

BENCHMARK_MAIN();
