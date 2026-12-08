#include <benchmark/benchmark.h>

#include "order_book/levels/price_level_manager.hpp"
#include "order_book/queues/order_queue_manager.hpp"
#include "order_book/validation/book_invariant_validator.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::validation;

static OrderHandle PopulateBook(OrderQueueManager& q_mgr, OrderId count) {
    OrderHandle first{};
    for (OrderId i = 1; i <= count; ++i) {
        const bool is_bid = (i % 2) == 0;
        const PriceTick p = is_bid ? (10000 - static_cast<PriceTick>(i % 50) * 10)
                                   : (10100 + static_cast<PriceTick>(i % 50) * 10);
        auto res = q_mgr.insert_order({i, p, 100, 100, is_bid ? BookSide::Bid : BookSide::Ask, {i, 0}});
        if (i == 1) first = res.handle;
    }
    return first;
}

static void BM_Invariant_FullValidation(benchmark::State& state) {
    const auto n = static_cast<OrderId>(state.range(0));
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    PopulateBook(q_mgr, n);
    BookInvariantValidator validator;

    for (auto _ : state) {
        benchmark::DoNotOptimize(validator.validate_full(bids, asks, q_mgr, n, "INST"));
    }
    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(n));
}
BENCHMARK(BM_Invariant_FullValidation)->Arg(100)->Arg(1000)->Arg(10000);

static void BM_Invariant_TargetedOrder(benchmark::State& state) {
    const auto n = static_cast<OrderId>(state.range(0));
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    auto h = PopulateBook(q_mgr, n);
    BookInvariantValidator validator;

    for (auto _ : state) {
        benchmark::DoNotOptimize(validator.validate_order(q_mgr, h, n, "INST"));
    }
    state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_Invariant_TargetedOrder)->Arg(100)->Arg(10000);

BENCHMARK_MAIN();
