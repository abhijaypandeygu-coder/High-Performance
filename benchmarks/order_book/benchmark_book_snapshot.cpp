#include <benchmark/benchmark.h>

#include "order_book/levels/price_level_manager.hpp"
#include "order_book/queues/order_queue_manager.hpp"
#include "order_book/snapshot/snapshot_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::snapshot;

static void PopulateOrders(OrderQueueManager& q_mgr, BookStateVersionManager& ver, OrderId count) {
    for (OrderId i = 1; i <= count; ++i) {
        const bool is_bid = (i % 2) == 0;
        const PriceTick p = is_bid ? (10000 - static_cast<PriceTick>(i % 50) * 10)
                                   : (10100 + static_cast<PriceTick>(i % 50) * 10);
        q_mgr.insert_order({i, p, 100, 100, is_bid ? BookSide::Bid : BookSide::Ask, {i, 0}});
        ver.commit_mutation();
    }
}

static void BM_Snapshot_Capture(benchmark::State& state) {
    const auto n = static_cast<OrderId>(state.range(0));
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver;
    PopulateOrders(q_mgr, ver, n);

    BookSnapshotBuilder builder;
    for (auto _ : state) {
        auto snap = builder.capture(bids, asks, ver, {"s", "INST", std::nullopt, "", ""});
        benchmark::DoNotOptimize(snap);
    }
    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(n));
}
BENCHMARK(BM_Snapshot_Capture)->Arg(100)->Arg(1000)->Arg(10000);

static void BM_Snapshot_SerializeAndLoad(benchmark::State& state) {
    const auto n = static_cast<OrderId>(state.range(0));
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver;
    PopulateOrders(q_mgr, ver, n);

    BookSnapshotBuilder builder;
    auto snap = builder.capture(bids, asks, ver, {"s", "INST", std::nullopt, "", ""});
    SnapshotLoader loader;

    for (auto _ : state) {
        auto json = SnapshotSerializer::to_canonical_json(snap);
        auto loaded = loader.parse_json_string(json);
        benchmark::DoNotOptimize(loaded);
    }
    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(n));
}
BENCHMARK(BM_Snapshot_SerializeAndLoad)->Arg(100)->Arg(1000)->Arg(10000);

static void BM_Snapshot_Restore(benchmark::State& state) {
    const auto n = static_cast<OrderId>(state.range(0));
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver;
    PopulateOrders(q_mgr, ver, n);

    BookSnapshotBuilder builder;
    auto snap = builder.capture(bids, asks, ver, {"s", "INST", std::nullopt, "", ""});
    BookRestorer restorer;

    for (auto _ : state) {
        BidSide rbids;
        AskSide rasks;
        PriceLevelManager rlvl(rbids, rasks);
        OrderQueueManager rq(rlvl);
        BookStateVersionManager rver;
        benchmark::DoNotOptimize(restorer.restore(snap, "INST", rbids, rasks, rq, rver));
    }
    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(n));
}
BENCHMARK(BM_Snapshot_Restore)->Arg(100)->Arg(1000)->Arg(10000);

BENCHMARK_MAIN();
