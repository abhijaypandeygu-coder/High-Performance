#include <gtest/gtest.h>

#include "matching_engine/limit_order_matching/limit_order_matcher.hpp"
#include "matching_engine/market_order_handling/market_order_handler.hpp"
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
using namespace lob::matching_engine::market_order_handling;

namespace {

InvariantValidationPolicy StrictPolicy() {
    return InvariantValidationPolicy{InvariantValidationMode::Full, 1, true, true, true};
}

} // namespace

TEST(MarketOrderExecutionTest, MultiLevelMarketBuyAndExactVwap) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    LimitOrderMatcher limit_matcher(StrictPolicy());
    MarketOrderHandler mkt_handler(StrictPolicy());

    // Asks: 100 (50), 101 (60), 102 (70)
    ASSERT_TRUE(limit_matcher.match({1, "AAPL", BookSide::Ask, 100, 50, TimeInForce::GTC, 1, 1}, bids, asks, q_mgr, ver_mgr).rested);
    ASSERT_TRUE(limit_matcher.match({2, "AAPL", BookSide::Ask, 101, 60, TimeInForce::GTC, 1, 2}, bids, asks, q_mgr, ver_mgr).rested);
    ASSERT_TRUE(limit_matcher.match({3, "AAPL", BookSide::Ask, 102, 70, TimeInForce::GTC, 1, 3}, bids, asks, q_mgr, ver_mgr).rested);

    auto res = mkt_handler.execute({10, "AAPL", BookSide::Bid, 150, RemainderDecision::CancelRemainder, 4, "src"},
                                   bids, asks, q_mgr, ver_mgr);
    EXPECT_EQ(res.status, MarketExecutionStatus::Filled);
    EXPECT_EQ(res.termination_reason, TerminationReason::QuantityFilled);
    EXPECT_EQ(res.executed_quantity, 150u);
    EXPECT_EQ(res.remaining_quantity, 0u);
    EXPECT_EQ(res.cancelled_quantity, 0u);
    EXPECT_EQ(res.price_levels_consumed, 3u);
    EXPECT_EQ(res.resting_orders_consumed, 2u);
    EXPECT_EQ(res.fill_count, 3u);
    EXPECT_TRUE(res.vwap.available);
    // 50*100 + 60*101 + 40*102 = 5000 + 6060 + 4080 = 15140
    EXPECT_EQ(res.vwap.notional_numerator, 15140);
    EXPECT_EQ(res.vwap.quantity_denominator, 150u);
    EXPECT_TRUE(bids.empty()); // Market order never rests

    OrderBookQueries q(bids, asks);
    EXPECT_EQ(q.best_ask()->price, 102);
    EXPECT_EQ(q.best_ask()->aggregate_quantity, 30u);
}

TEST(MarketOrderExecutionTest, MarketSellInsufficientLiquidityCancelsRemainder) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    LimitOrderMatcher limit_matcher(StrictPolicy());
    MarketOrderHandler mkt_handler(StrictPolicy());

    ASSERT_TRUE(limit_matcher.match({1, "AAPL", BookSide::Bid, 105, 40, TimeInForce::GTC, 1, 1}, bids, asks, q_mgr, ver_mgr).rested);
    ASSERT_TRUE(limit_matcher.match({2, "AAPL", BookSide::Bid, 104, 30, TimeInForce::GTC, 1, 2}, bids, asks, q_mgr, ver_mgr).rested);

    auto res = mkt_handler.execute({20, "AAPL", BookSide::Ask, 100, RemainderDecision::CancelRemainder, 3, "src"},
                                   bids, asks, q_mgr, ver_mgr);
    EXPECT_EQ(res.status, MarketExecutionStatus::CancelledRemainder);
    EXPECT_EQ(res.termination_reason, TerminationReason::LiquidityExhausted);
    EXPECT_EQ(res.executed_quantity, 70u);
    EXPECT_EQ(res.remaining_quantity, 30u);
    EXPECT_EQ(res.cancelled_quantity, 30u);
    EXPECT_EQ(res.executed_quantity + res.remaining_quantity, res.requested_quantity);
    EXPECT_TRUE(bids.empty());
    EXPECT_TRUE(asks.empty()); // Remainder never rests
}

TEST(MarketOrderExecutionTest, EmptyBookAndRejectIfUnfilled) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    MarketOrderHandler mkt_handler(StrictPolicy());

    auto unfilled = mkt_handler.execute({1, "AAPL", BookSide::Bid, 50, RemainderDecision::CancelRemainder, 1, ""},
                                        bids, asks, q_mgr, ver_mgr);
    EXPECT_EQ(unfilled.status, MarketExecutionStatus::Unfilled);
    EXPECT_EQ(unfilled.termination_reason, TerminationReason::NoOpposingLiquidity);
    EXPECT_EQ(unfilled.executed_quantity, 0u);
    EXPECT_EQ(unfilled.cancelled_quantity, 50u);
    EXPECT_FALSE(unfilled.vwap.available);

    auto rejected = mkt_handler.execute({2, "AAPL", BookSide::Ask, 50, RemainderDecision::RejectIfUnfilled, 2, ""},
                                        bids, asks, q_mgr, ver_mgr);
    EXPECT_EQ(rejected.status, MarketExecutionStatus::Rejected);
    EXPECT_EQ(rejected.termination_reason, TerminationReason::NoOpposingLiquidity);
}
