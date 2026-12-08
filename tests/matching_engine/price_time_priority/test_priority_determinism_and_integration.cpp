#include <gtest/gtest.h>
#include <vector>

#include "matching_engine/limit_order_matching/limit_order_matcher.hpp"
#include "matching_engine/market_order_handling/market_order_handler.hpp"
#include "matching_engine/price_time_priority/order_priority_engine.hpp"
#include "order_book/levels/price_level_manager.hpp"
#include "order_book/snapshot/snapshot_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::snapshot;
using namespace lob::matching_engine::limit_order_matching;
using namespace lob::matching_engine::market_order_handling;
using namespace lob::matching_engine::price_time_priority;

TEST(PriorityIntegrationTest, ReplayDeterminismAndSnapshotPreservesPriority) {
    auto run_sim = []() {
        BidSide bids;
        AskSide asks;
        PriceLevelManager lvl_mgr(bids, asks);
        OrderQueueManager q_mgr(lvl_mgr);
        BookStateVersionManager ver_mgr;
        OrderPriorityEngine prio_engine;
        LimitOrderMatcher limit_matcher;
        MarketOrderHandler mkt_handler;

        std::vector<OrderId> exec_order;
        for (OrderId id = 1; id <= 5; ++id) {
            auto pa = prio_engine.assign_new_priority(id);
            EXPECT_TRUE(pa.ok);
            limit_matcher.match({id, "AAPL", BookSide::Ask, 100, 10, TimeInForce::GTC, 1,
                                 pa.assigned_key.secondary_sequence},
                                bids, asks, q_mgr, ver_mgr);
        }

        // Snapshot & restore before matching
        SnapshotManager snap_mgr;
        auto snap = snap_mgr.capture(bids, asks, ver_mgr, {"s1", "AAPL", std::nullopt, "", ""});

        BidSide rbids;
        AskSide rasks;
        PriceLevelManager rlvl(rbids, rasks);
        OrderQueueManager rq(rlvl);
        BookStateVersionManager rver;
        BookRestorer restorer;
        EXPECT_TRUE(restorer.restore(snap, "AAPL", rbids, rasks, rq, rver).ok());

        auto mres = mkt_handler.execute(
            {100, "AAPL", BookSide::Bid, 50, RemainderDecision::CancelRemainder, 10, "sim"},
            rbids, rasks, rq, rver);
        for (const auto& f : mres.fills) {
            exec_order.push_back(f.resting_order_id);
        }
        return exec_order;
    };

    const auto run1 = run_sim();
    const auto run2 = run_sim();
    EXPECT_EQ(run1, (std::vector<OrderId>{1, 2, 3, 4, 5}));
    EXPECT_EQ(run1, run2);
}
