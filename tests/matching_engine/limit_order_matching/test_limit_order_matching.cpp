#include <gtest/gtest.h>

#include "matching_engine/limit_order_matching/limit_order_matcher.hpp"
#include "order_book/levels/price_level_manager.hpp"
#include "order_book/queries/order_book_queries.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::queries;
using namespace lob::order_book::snapshot;
using namespace lob::order_book::validation;
using namespace lob::matching_engine::limit_order_matching;

namespace {

InvariantValidationPolicy StrictPolicy() {
    return InvariantValidationPolicy{InvariantValidationMode::Full, 1, true, true, true};
}

} // namespace

TEST(LimitOrderMatchingTest, MultiLevelBuySweepAndPriceProtection) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    LimitOrderMatcher matcher(StrictPolicy());

    // Resting asks: 101 (100), 102 (80), 103 (120), 106 (200)
    ASSERT_TRUE(matcher.match({1, "AAPL", BookSide::Ask, 101, 100, TimeInForce::GTC, 1, 1}, bids, asks, q_mgr, ver_mgr).rested);
    ASSERT_TRUE(matcher.match({2, "AAPL", BookSide::Ask, 102, 80, TimeInForce::GTC, 1, 2}, bids, asks, q_mgr, ver_mgr).rested);
    ASSERT_TRUE(matcher.match({3, "AAPL", BookSide::Ask, 103, 120, TimeInForce::GTC, 1, 3}, bids, asks, q_mgr, ver_mgr).rested);
    ASSERT_TRUE(matcher.match({4, "AAPL", BookSide::Ask, 106, 200, TimeInForce::GTC, 1, 4}, bids, asks, q_mgr, ver_mgr).rested);

    // Incoming Buy: limit 105, qty 250 -> fills 100@101, 80@102, 70@103
    auto res = matcher.match({5, "AAPL", BookSide::Bid, 105, 250, TimeInForce::GTC, 1, 5}, bids, asks, q_mgr, ver_mgr);
    EXPECT_EQ(res.status, MatchingStatus::Filled);
    EXPECT_EQ(res.executed_quantity, 250u);
    EXPECT_EQ(res.residual_quantity, 0u);
    EXPECT_FALSE(res.rested);
    ASSERT_EQ(res.fills.size(), 3u);
    EXPECT_EQ(res.fills[0].execution_price, 101);
    EXPECT_EQ(res.fills[0].executed_quantity, 100u);
    EXPECT_EQ(res.fills[1].execution_price, 102);
    EXPECT_EQ(res.fills[1].executed_quantity, 80u);
    EXPECT_EQ(res.fills[2].execution_price, 103);
    EXPECT_EQ(res.fills[2].executed_quantity, 70u);

    // Remaining ask at 103 has 50; 106 untouched
    OrderBookQueries queries(bids, asks);
    EXPECT_EQ(queries.best_ask()->price, 103);
    EXPECT_EQ(queries.best_ask()->aggregate_quantity, 50u);
}

TEST(LimitOrderMatchingTest, SellCrossingFifoAndPartialResidualResting) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    LimitOrderMatcher matcher(StrictPolicy());

    // Two bids at 105 (FIFO: order 10 then order 11), one bid at 104
    ASSERT_TRUE(matcher.match({10, "AAPL", BookSide::Bid, 105, 30, TimeInForce::GTC, 1, 1}, bids, asks, q_mgr, ver_mgr).rested);
    ASSERT_TRUE(matcher.match({11, "AAPL", BookSide::Bid, 105, 40, TimeInForce::GTC, 1, 2}, bids, asks, q_mgr, ver_mgr).rested);
    ASSERT_TRUE(matcher.match({12, "AAPL", BookSide::Bid, 104, 50, TimeInForce::GTC, 1, 3}, bids, asks, q_mgr, ver_mgr).rested);

    // Incoming Sell GTC at 105, qty 100 -> fills 30 (id 10), 40 (id 11), rests 30 at 105 (104 is below limit 105)
    auto res = matcher.match({13, "AAPL", BookSide::Ask, 105, 100, TimeInForce::GTC, 1, 4}, bids, asks, q_mgr, ver_mgr);
    EXPECT_EQ(res.status, MatchingStatus::PartiallyFilledResting);
    EXPECT_EQ(res.executed_quantity, 70u);
    EXPECT_EQ(res.residual_quantity, 30u);
    EXPECT_TRUE(res.rested);
    ASSERT_EQ(res.fills.size(), 2u);
    EXPECT_EQ(res.fills[0].resting_order_id, 10u);
    EXPECT_EQ(res.fills[1].resting_order_id, 11u);

    OrderBookQueries queries(bids, asks);
    EXPECT_EQ(queries.best_bid()->price, 104);
    EXPECT_EQ(queries.best_ask()->price, 105);
    EXPECT_EQ(queries.best_ask()->aggregate_quantity, 30u);
}

TEST(LimitOrderMatchingTest, IocFokAndTickValidation) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    LimitOrderMatcher matcher(StrictPolicy());

    ASSERT_TRUE(matcher.match({1, "AAPL", BookSide::Ask, 100, 50, TimeInForce::GTC, 5, 1}, bids, asks, q_mgr, ver_mgr).rested);

    // Tick misalignment rejected
    auto bad_tick = matcher.match({2, "AAPL", BookSide::Bid, 102, 10, TimeInForce::GTC, 5, 2}, bids, asks, q_mgr, ver_mgr);
    EXPECT_EQ(bad_tick.status, MatchingStatus::RejectedInvalidPrice);

    // FOK insufficient liquidity -> zero mutation
    const auto ver_before = ver_mgr.current_version();
    auto fok_fail = matcher.match({3, "AAPL", BookSide::Bid, 100, 80, TimeInForce::FOK, 5, 3}, bids, asks, q_mgr, ver_mgr);
    EXPECT_EQ(fok_fail.status, MatchingStatus::RejectedInsufficientLiquidityFok);
    EXPECT_EQ(fok_fail.executed_quantity, 0u);
    EXPECT_EQ(ver_mgr.current_version(), ver_before);
    EXPECT_EQ(asks.best_ask(), 100);

    // IOC partial fill + cancel residual
    auto ioc_res = matcher.match({4, "AAPL", BookSide::Bid, 100, 80, TimeInForce::IOC, 5, 4}, bids, asks, q_mgr, ver_mgr);
    EXPECT_EQ(ioc_res.status, MatchingStatus::PartiallyFilledCancelled);
    EXPECT_EQ(ioc_res.executed_quantity, 50u);
    EXPECT_EQ(ioc_res.residual_quantity, 30u);
    EXPECT_TRUE(ioc_res.residual_cancelled);
    EXPECT_FALSE(ioc_res.rested);
    EXPECT_TRUE(bids.empty());
    EXPECT_TRUE(asks.empty());
}
