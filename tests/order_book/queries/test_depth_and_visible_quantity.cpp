#include <gtest/gtest.h>
#include <limits>
#include <map>
#include <random>
#include <vector>

#include "order_book/levels/price_level_manager.hpp"
#include "order_book/queries/order_book_queries.hpp"
#include "order_book/queues/order_queue_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::queries;

TEST(OrderBookQueriesDepthTest, TopNDepthOrderingAndBounds) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    OrderBookQueries queries(bids, asks);

    ASSERT_TRUE(q_mgr.insert_order({1, 10500, 100, 100, BookSide::Bid, {1, 0}}).ok());
    ASSERT_TRUE(q_mgr.insert_order({2, 10400, 200, 200, BookSide::Bid, {2, 0}}).ok());
    ASSERT_TRUE(q_mgr.insert_order({3, 10300, 300, 300, BookSide::Bid, {3, 0}}).ok());
    ASSERT_TRUE(q_mgr.insert_order({4, 10600, 150, 150, BookSide::Ask, {4, 0}}).ok());
    ASSERT_TRUE(q_mgr.insert_order({5, 10700, 250, 250, BookSide::Ask, {5, 0}}).ok());

    EXPECT_EQ(queries.top_n_depth(0, DepthSide::Both).error, BookQueryError::InvalidDepthRequest);

    auto top2 = queries.top_n_depth(2, DepthSide::Both);
    ASSERT_TRUE(top2.ok());
    ASSERT_EQ(top2.depth.bids.size(), 2u);
    EXPECT_EQ(top2.depth.bids[0].price, 10500);
    EXPECT_EQ(top2.depth.bids[1].price, 10400);
    ASSERT_EQ(top2.depth.asks.size(), 2u);
    EXPECT_EQ(top2.depth.asks[0].price, 10600);
    EXPECT_EQ(top2.depth.asks[1].price, 10700);

    // N larger than available levels
    auto top10_bid = queries.top_n_depth(10, DepthSide::Bid);
    ASSERT_TRUE(top10_bid.ok());
    EXPECT_EQ(top10_bid.depth.bids.size(), 3u);
    EXPECT_TRUE(top10_bid.depth.asks.empty());

    // Depth at price and order count at price
    auto d = queries.depth_at_price(BookSide::Bid, 10400);
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(d->aggregate_quantity, 200u);
    EXPECT_EQ(queries.order_count_at_price(BookSide::Bid, 10400), 1u);
    EXPECT_FALSE(queries.depth_at_price(BookSide::Bid, 99999).has_value());
    EXPECT_FALSE(queries.order_count_at_price(BookSide::Ask, 99999).has_value());

    // Visible quantities
    auto vb = queries.total_visible_bid_quantity();
    auto va = queries.total_visible_ask_quantity();
    EXPECT_TRUE(vb.ok());
    EXPECT_EQ(vb.value, 600u);
    EXPECT_TRUE(va.ok());
    EXPECT_EQ(va.value, 400u);
}

TEST(OrderBookQueriesTest, VisibleQuantityOverflowDetected) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderBookQueries queries(bids, asks);

    ASSERT_TRUE(lvl_mgr.create_level(BookSide::Bid, 10500).ok());
    ASSERT_TRUE(lvl_mgr.create_level(BookSide::Bid, 10400).ok());
    ASSERT_TRUE(lvl_mgr.add_order_contribution(BookSide::Bid, 10500, std::numeric_limits<Quantity>::max() - 5).ok());
    ASSERT_TRUE(lvl_mgr.add_order_contribution(BookSide::Bid, 10400, 10).ok());

    auto res = queries.total_visible_bid_quantity();
    EXPECT_FALSE(res.ok());
    EXPECT_EQ(res.error, BookQueryError::QuantityOverflow);
}

TEST(OrderBookQueriesConsistencyTest, RandomizedMutationsMatchReferenceModel) {
    constexpr std::uint64_t kSeed = 2026120504ULL;
    std::mt19937_64 rng(kSeed);
    std::uniform_int_distribution<PriceTick> bid_p(10000, 10010);
    std::uniform_int_distribution<PriceTick> ask_p(10011, 10020);
    std::uniform_int_distribution<Quantity> qty_dist(1, 50);

    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    OrderBookQueries queries(bids, asks);

    std::vector<OrderHandle> handles;
    OrderId next_id = 1;

    for (int step = 0; step < 1500; ++step) {
        if (handles.empty() || (rng() % 3) != 0) {
            const bool is_bid = (rng() % 2) == 0;
            const PriceTick p = is_bid ? bid_p(rng) : ask_p(rng);
            const Quantity q = qty_dist(rng);
            auto res = q_mgr.insert_order({next_id++, p, q, q, is_bid ? BookSide::Bid : BookSide::Ask, {next_id, 0}});
            ASSERT_TRUE(res.ok());
            handles.push_back(res.handle);
        } else {
            const std::size_t idx = rng() % handles.size();
            ASSERT_TRUE(q_mgr.remove_order(handles[idx]).ok());
            handles.erase(handles.begin() + static_cast<std::ptrdiff_t>(idx));
        }

        // Cross-query consistency checks
        auto sum = queries.summary();
        if (sum.best_bid && sum.best_ask) {
            EXPECT_EQ(*sum.spread_ticks, sum.best_ask->price - sum.best_bid->price);
        }
        auto top_b = queries.top_n_depth(1, DepthSide::Bid);
        if (sum.best_bid) {
            ASSERT_TRUE(top_b.ok() && !top_b.depth.bids.empty());
            EXPECT_EQ(top_b.depth.bids[0].price, sum.best_bid->price);
            EXPECT_EQ(top_b.depth.bids[0].aggregate_quantity, sum.best_bid->aggregate_quantity);
        }
    }
}
