#include <gtest/gtest.h>
#include <limits>

#include "order_book/levels/price_level_manager.hpp"
#include "order_book/queries/order_book_queries.hpp"
#include "order_book/queues/order_queue_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::queries;

TEST(OrderBookQueriesBestPriceTest, EmptyAndOneSidedAndTwoSided) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    OrderBookQueries queries(bids, asks);

    // Empty book
    EXPECT_FALSE(queries.best_bid().has_value());
    EXPECT_FALSE(queries.best_ask().has_value());
    EXPECT_EQ(queries.market_state(), BookMarketState::Empty);
    EXPECT_EQ(queries.spread().error, BookQueryError::BothSidesEmpty);
    EXPECT_EQ(queries.mid_price().error, BookQueryError::BothSidesEmpty);

    // Bids only
    ASSERT_TRUE(q_mgr.insert_order({1, 10500, 40, 40, BookSide::Bid, {1, 0}}).ok());
    ASSERT_TRUE(q_mgr.insert_order({2, 10400, 25, 25, BookSide::Bid, {2, 0}}).ok());
    EXPECT_EQ(queries.market_state(), BookMarketState::OneSided);
    ASSERT_TRUE(queries.best_bid().has_value());
    EXPECT_EQ(queries.best_bid()->price, 10500);
    EXPECT_EQ(queries.best_bid()->aggregate_quantity, 40u);
    EXPECT_EQ(queries.best_bid()->order_count, 1u);
    EXPECT_EQ(queries.spread().error, BookQueryError::EmptyAskSide);
    EXPECT_EQ(queries.mid_price().error, BookQueryError::EmptyAskSide);

    // Add ask -> Normal market
    ASSERT_TRUE(q_mgr.insert_order({3, 10600, 55, 55, BookSide::Ask, {3, 0}}).ok());
    EXPECT_EQ(queries.market_state(), BookMarketState::Normal);
    auto sp = queries.spread();
    EXPECT_TRUE(sp.ok());
    EXPECT_EQ(sp.spread_ticks, 100);
    auto mp = queries.mid_price();
    EXPECT_TRUE(mp.ok());
    EXPECT_EQ(mp.mid, (MidPrice{10550, 1}));
}

TEST(OrderBookQueriesSpreadMidTest, LockedCrossedAndHalfTickMid) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    OrderBookQueries queries(bids, asks);

    // Odd sum -> half-tick rational
    ASSERT_TRUE(q_mgr.insert_order({1, 10500, 10, 10, BookSide::Bid, {1, 0}}).ok());
    ASSERT_TRUE(q_mgr.insert_order({2, 10501, 10, 10, BookSide::Ask, {2, 0}}).ok());
    auto mp = queries.mid_price();
    ASSERT_TRUE(mp.ok());
    EXPECT_EQ(mp.mid, (MidPrice{21001, 2}));
    EXPECT_DOUBLE_EQ(mp.mid.to_double(), 10500.5);

    // Locked book (bid == ask)
    ASSERT_TRUE(q_mgr.insert_order({3, 10501, 10, 10, BookSide::Bid, {3, 0}}).ok());
    EXPECT_EQ(queries.market_state(), BookMarketState::Locked);
    EXPECT_EQ(queries.spread().spread_ticks, 0);

    // Crossed book (bid > ask)
    ASSERT_TRUE(q_mgr.insert_order({4, 10505, 10, 10, BookSide::Bid, {4, 0}}).ok());
    EXPECT_EQ(queries.market_state(), BookMarketState::Crossed);
    auto sp_cross = queries.spread();
    EXPECT_TRUE(sp_cross.ok());
    EXPECT_EQ(sp_cross.spread_ticks, -4);
}
