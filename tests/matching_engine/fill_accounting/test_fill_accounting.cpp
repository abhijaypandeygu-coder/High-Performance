#include <gtest/gtest.h>

#include "matching_engine/fill_accounting/execution_accounting_engine.hpp"
#include "matching_engine/limit_order_matching/limit_order_matcher.hpp"
#include "order_book/levels/price_level_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::snapshot;
using namespace lob::matching_engine::limit_order_matching;
using namespace lob::matching_engine::fill_accounting;

TEST(FillAccountingTest, MultiFillVwapDuplicateAndOverfillPrevention) {
    ExecutionAccountingEngine acc;
    ASSERT_EQ(acc.register_order(100, 150), AccountingError::None);

    // Fill 1: 40 @ 100
    auto r1 = acc.apply_fill({1, 1, 100, 201, std::nullopt, "AAPL", BookSide::Bid, 100, 40, 10});
    ASSERT_TRUE(r1.ok());
    EXPECT_EQ(r1.updated_filled_quantity, 40u);
    EXPECT_EQ(r1.updated_remaining_quantity, 110u);

    // Duplicate fill_id=1 rejected atomically
    auto dup = acc.apply_fill({1, 2, 100, 201, std::nullopt, "AAPL", BookSide::Bid, 100, 40, 11});
    EXPECT_FALSE(dup.ok());
    EXPECT_TRUE(dup.duplicate);
    EXPECT_EQ(dup.error, AccountingError::DuplicateFillId);

    // Fill 2: 60 @ 101, Fill 3: 50 @ 102
    ASSERT_TRUE(acc.apply_fill({2, 2, 100, 202, std::nullopt, "AAPL", BookSide::Bid, 101, 60, 12}).ok());
    ASSERT_TRUE(acc.apply_fill({3, 3, 100, 203, std::nullopt, "AAPL", BookSide::Bid, 102, 50, 13}).ok());

    // Overfill rejected without mutating state
    auto over = acc.apply_fill({4, 4, 100, 204, std::nullopt, "AAPL", BookSide::Bid, 103, 1, 14});
    EXPECT_EQ(over.error, AccountingError::OverfillOrder);

    auto ord = acc.get_order(100);
    ASSERT_TRUE(ord.has_value());
    EXPECT_EQ(ord->filled_quantity, 150u);
    EXPECT_EQ(ord->remaining_quantity, 0u);
    EXPECT_EQ(ord->fill_count, 3u);
    // 40*100 + 60*101 + 50*102 = 4000 + 6060 + 5100 = 15160
    EXPECT_EQ(ord->vwap().notional_numerator, 15160);
    EXPECT_EQ(ord->vwap().quantity_denominator, 150u);
    EXPECT_TRUE(acc.reconcile_order(100));
}

TEST(FillAccountingTest, ParentAggregationCancellationAndMatcherIntegration) {
    ExecutionAccountingEngine acc;
    ASSERT_EQ(acc.register_parent_order(9000, 200), AccountingError::None);
    ASSERT_EQ(acc.register_order(101, 100, 9000), AccountingError::None);
    ASSERT_EQ(acc.register_order(102, 100, 9000), AccountingError::None);

    // Child 101 fills 60 @ 100, cancels 40
    ASSERT_TRUE(acc.apply_fill({10, 1, 101, 301, 9000, "AAPL", BookSide::Bid, 100, 60, 1}).ok());
    ASSERT_EQ(acc.record_cancellation(101, 40), AccountingError::None);
    EXPECT_TRUE(acc.reconcile_order(101));

    // Child 102 fills 40 @ 105
    ASSERT_TRUE(acc.apply_fill({11, 2, 102, 302, 9000, "AAPL", BookSide::Bid, 105, 40, 2}).ok());

    // Child 103 has 100 remaining, but parent only has 60 remaining -> OverfillParent
    ASSERT_EQ(acc.register_order(103, 100, 9000), AccountingError::None);
    auto p_over = acc.apply_fill({12, 3, 103, 303, 9000, "AAPL", BookSide::Bid, 105, 70, 3});
    EXPECT_EQ(p_over.error, AccountingError::OverfillParent);

    auto p = acc.get_parent(9000);
    ASSERT_TRUE(p.has_value());
    EXPECT_EQ(p->filled_quantity, 100u);
    EXPECT_EQ(p->cancelled_quantity, 40u);
    EXPECT_EQ(p->remaining_quantity, 60u);
    EXPECT_EQ(p->child_order_count, 3u);
    EXPECT_EQ(p->filled_child_order_count, 2u);
    EXPECT_DOUBLE_EQ(p->completion_percentage(), 50.0);
    // 60*100 + 40*105 = 6000 + 4200 = 10200
    EXPECT_EQ(p->vwap().notional_numerator, 10200);
    EXPECT_EQ(p->vwap().quantity_denominator, 100u);

    // M04.01 integration
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    LimitOrderMatcher matcher;
    matcher.match({1, "AAPL", BookSide::Ask, 100, 30, TimeInForce::GTC, 1, 1}, bids, asks, q_mgr, ver_mgr);
    matcher.match({2, "AAPL", BookSide::Ask, 101, 20, TimeInForce::GTC, 1, 2}, bids, asks, q_mgr, ver_mgr);
    auto mres = matcher.match({3, "AAPL", BookSide::Bid, 101, 50, TimeInForce::GTC, 1, 3}, bids, asks, q_mgr, ver_mgr);

    ASSERT_EQ(acc.register_order(3, 50), AccountingError::None);
    auto applied = acc.apply_pending_fills(3, mres.fills, 5000, "AAPL", 100);
    ASSERT_EQ(applied.size(), 2u);
    EXPECT_TRUE(applied[0].ok());
    EXPECT_TRUE(applied[1].ok());
    EXPECT_TRUE(acc.reconcile_order(3));
    EXPECT_EQ(acc.get_order(3)->filled_quantity, 50u);
}
