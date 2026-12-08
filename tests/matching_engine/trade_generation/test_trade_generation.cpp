#include <gtest/gtest.h>

#include "matching_engine/fill_accounting/execution_accounting_engine.hpp"
#include "matching_engine/market_order_handling/market_order_handler.hpp"
#include "matching_engine/limit_order_matching/limit_order_matcher.hpp"
#include "matching_engine/trade_generation/trade_generator.hpp"
#include "order_book/levels/price_level_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::snapshot;
using namespace lob::matching_engine::limit_order_matching;
using namespace lob::matching_engine::market_order_handling;
using namespace lob::matching_engine::fill_accounting;
using namespace lob::matching_engine::trade_generation;

TEST(TradeGenerationTest, ValidationDeduplicationAndPublicationRetry) {
    InMemoryTradeEventSink sink;
    TradeGenerator gen("RUN_01", &sink, false);

    // Same maker & taker rejected
    auto bad_same = gen.generate_trade({1, 1, 100, 100, std::nullopt, "AAPL", BookSide::Bid, 10500, 10, 1000});
    EXPECT_FALSE(bad_same.accepted);
    EXPECT_EQ(bad_same.error, TradeValidationError::SameMakerAndTaker);
    EXPECT_EQ(sink.events().size(), 0u);

    // Missing timestamp rejected when allow_zero_timestamp == false
    auto bad_ts = gen.generate_trade({1, 1, 100, 200, std::nullopt, "AAPL", BookSide::Bid, 10500, 10, 0});
    EXPECT_EQ(bad_ts.error, TradeValidationError::MissingTimestamp);

    // Simulated publication failure preserves committed trade and retries idempotently
    sink.set_fail_next_publish(true);
    auto r1 = gen.generate_trade({10, 1, 100, 200, std::nullopt, "AAPL", BookSide::Bid, 10500, 25, 5000});
    ASSERT_TRUE(r1.accepted);
    EXPECT_EQ(r1.publication_status, PublicationStatus::Failed);
    EXPECT_EQ(gen.trade_count(), 1u);
    EXPECT_EQ(sink.events().size(), 0u);

    // Duplicate fill_id rejected without creating a second trade
    auto dup = gen.generate_trade({10, 1, 100, 200, std::nullopt, "AAPL", BookSide::Bid, 10500, 25, 5000});
    EXPECT_FALSE(dup.accepted);
    EXPECT_TRUE(dup.duplicate_detected);
    EXPECT_EQ(gen.trade_count(), 1u);

    // Retry succeeds without duplicating trade
    EXPECT_EQ(gen.retry_failed_publications(), 1u);
    EXPECT_EQ(sink.events().size(), 1u);
    EXPECT_EQ(sink.events()[0].trade_id, r1.trade_id);
    EXPECT_EQ(gen.trade_count(), 1u);

    // Lookups
    auto by_id = gen.find_by_trade_id(r1.trade_id);
    ASSERT_TRUE(by_id.has_value());
    EXPECT_EQ(by_id->maker_order_id, 200u);
    EXPECT_EQ(by_id->taker_order_id, 100u);
    EXPECT_EQ(by_id->maker_side, BookSide::Ask);
    EXPECT_EQ(by_id->taker_side, BookSide::Bid);
    EXPECT_TRUE(gen.find_by_fill_id(10).has_value());
    EXPECT_EQ(gen.find_by_maker(200).size(), 1u);
    EXPECT_EQ(gen.find_by_taker(100).size(), 1u);
    EXPECT_EQ(gen.find_by_instrument("AAPL").size(), 1u);
}

TEST(TradeGenerationTest, EndToEndMatchingAccountingAndTrades) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    LimitOrderMatcher limit_matcher;
    MarketOrderHandler mkt_handler;
    ExecutionAccountingEngine acc;
    InMemoryTradeEventSink sink;
    TradeGenerator trade_gen("RUN_E2E", &sink, true);

    limit_matcher.match({1, "AAPL", BookSide::Ask, 100, 30, TimeInForce::GTC, 1, 1}, bids, asks, q_mgr, ver_mgr);
    limit_matcher.match({2, "AAPL", BookSide::Ask, 101, 40, TimeInForce::GTC, 1, 2}, bids, asks, q_mgr, ver_mgr);

    auto mres = mkt_handler.execute({50, "AAPL", BookSide::Bid, 60, RemainderDecision::CancelRemainder, 3, "sim"},
                                    bids, asks, q_mgr, ver_mgr);
    ASSERT_EQ(acc.register_order(50, 60), AccountingError::None);
    acc.apply_pending_fills(50, mres.fills, 1000, "AAPL", 9999);
    auto ord = acc.get_order(50);
    ASSERT_TRUE(ord.has_value());

    auto t_res = trade_gen.generate_trades(ord->fills);
    ASSERT_EQ(t_res.size(), 2u);
    EXPECT_TRUE(t_res[0].accepted);
    EXPECT_TRUE(t_res[1].accepted);
    EXPECT_EQ(trade_gen.trade_count(), 2u);
    EXPECT_EQ(sink.events().size(), 2u);

    Quantity trade_qty_sum = 0;
    for (const auto& tr : trade_gen.all_trades()) {
        trade_qty_sum += tr.execution_quantity;
    }
    EXPECT_EQ(trade_qty_sum, ord->filled_quantity);
}
