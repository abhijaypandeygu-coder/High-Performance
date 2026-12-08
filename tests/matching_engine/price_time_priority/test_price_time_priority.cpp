#include <gtest/gtest.h>
#include <limits>

#include "matching_engine/price_time_priority/order_priority_engine.hpp"
#include "order_book/levels/price_level_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::matching_engine::price_time_priority;

TEST(PriceTimePriorityTest, BestPriceAndPriceComparison) {
    OrderPriorityEngine engine;
    EXPECT_TRUE(engine.is_better_price(BookSide::Bid, 10500, 10400));
    EXPECT_FALSE(engine.is_better_price(BookSide::Bid, 10400, 10500));
    EXPECT_TRUE(engine.is_better_price(BookSide::Ask, 10600, 10700));
    EXPECT_FALSE(engine.is_better_price(BookSide::Ask, 10700, 10600));

    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);

    EXPECT_FALSE(engine.best_opposing_price(bids, asks, BookSide::Bid).has_value());
    EXPECT_FALSE(engine.best_opposing_price(bids, asks, BookSide::Ask).has_value());

    ASSERT_TRUE(q_mgr.insert_order({1, 10400, 10, 10, BookSide::Bid, {1, 1}}).ok());
    ASSERT_TRUE(q_mgr.insert_order({2, 10500, 20, 20, BookSide::Bid, {1, 2}}).ok());
    ASSERT_TRUE(q_mgr.insert_order({3, 10700, 30, 30, BookSide::Ask, {1, 3}}).ok());
    ASSERT_TRUE(q_mgr.insert_order({4, 10600, 40, 40, BookSide::Ask, {1, 4}}).ok());

    EXPECT_EQ(engine.best_opposing_price(bids, asks, BookSide::Bid), 10600);
    EXPECT_EQ(engine.best_opposing_price(bids, asks, BookSide::Ask), 10500);
    EXPECT_EQ(engine.best_opposing_head(bids, asks, q_mgr, BookSide::Bid)->order_id, 4u);
    EXPECT_EQ(engine.best_opposing_head(bids, asks, q_mgr, BookSide::Ask)->order_id, 2u);
}

TEST(PriceTimePriorityTest, SamePriceTimeComparisonAndDeterministicTieBreak) {
    OrderPriorityEngine engine;
    auto c1 = engine.compare_same_price(10, {1, 1}, 20, {1, 2});
    EXPECT_EQ(c1.higher_order_id, 10u);
    EXPECT_EQ(c1.lower_order_id, 20u);
    EXPECT_FALSE(c1.is_tie);

    // Identical PriorityKey -> deterministic tie-break by smaller OrderId
    auto c2 = engine.compare_same_price(200, {1, 5}, 100, {1, 5});
    EXPECT_TRUE(c2.is_tie);
    EXPECT_TRUE(c2.tie_broken_by_order_id);
    EXPECT_EQ(c2.higher_order_id, 100u);
    EXPECT_EQ(c2.lower_order_id, 200u);
}

TEST(PriceTimePriorityTest, ModificationDispositionsAndUnsupportedPolicyRejected) {
    OrderPriorityEngine engine;
    EXPECT_EQ(engine.evaluate_modification(ModificationEventType::NewOrder), PriorityDisposition::AssignNew);
    EXPECT_EQ(engine.evaluate_modification(ModificationEventType::PartialFill), PriorityDisposition::Preserve);
    EXPECT_EQ(engine.evaluate_modification(ModificationEventType::QuantityDecrease), PriorityDisposition::Preserve);
    EXPECT_EQ(engine.evaluate_modification(ModificationEventType::QuantityIncrease), PriorityDisposition::Reset);
    EXPECT_EQ(engine.evaluate_modification(ModificationEventType::PriceModification), PriorityDisposition::Reset);
    EXPECT_EQ(engine.evaluate_modification(ModificationEventType::CancelAndReplace), PriorityDisposition::AssignNew);
    EXPECT_EQ(engine.evaluate_modification(ModificationEventType::FullFill), PriorityDisposition::Remove);
    EXPECT_EQ(engine.evaluate_modification(ModificationEventType::Rejected), PriorityDisposition::None);

    PriorityPolicyConfig unsupported;
    unsupported.method = PriorityMethod::ProRata;
    auto res = PriorityPolicyFactory::create(unsupported);
    EXPECT_FALSE(res.ok);
    EXPECT_EQ(res.policy, nullptr);
}

TEST(PriceTimePriorityTest, SequenceAllocatorOverflowEpochAndRestore) {
    PrioritySequenceAllocator alloc(1, std::numeric_limits<std::uint64_t>::max());
    auto k1 = alloc.allocate();
    ASSERT_TRUE(k1.has_value());
    EXPECT_TRUE(alloc.exhausted());
    EXPECT_FALSE(alloc.allocate().has_value());

    alloc.advance_epoch();
    EXPECT_EQ(alloc.epoch(), 2u);
    EXPECT_FALSE(alloc.exhausted());
    auto k2 = alloc.allocate();
    ASSERT_TRUE(k2.has_value());
    EXPECT_EQ(*k2, (PriorityKey{2, 1}));

    alloc.restore(5, 42);
    auto k3 = alloc.allocate();
    ASSERT_TRUE(k3.has_value());
    EXPECT_EQ(*k3, (PriorityKey{5, 42}));
}
