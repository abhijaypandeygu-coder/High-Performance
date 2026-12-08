#include <gtest/gtest.h>

#include "order_book/queues/order_queue_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;

TEST(OrderQueueManagerTest, FifoInsertHeadTailPositionAndRemoval) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager level_mgr(bids, asks);
    OrderQueueManager q_mgr(level_mgr);

    auto r1 = q_mgr.insert_order({101, 10500, 50, 50, BookSide::Bid, {1, 0}});
    auto r2 = q_mgr.insert_order({102, 10500, 30, 30, BookSide::Bid, {2, 0}});
    auto r3 = q_mgr.insert_order({103, 10500, 20, 20, BookSide::Bid, {3, 0}});
    ASSERT_TRUE(r1.ok());
    ASSERT_TRUE(r2.ok());
    ASSERT_TRUE(r3.ok());

    // Duplicate order ID rejected
    EXPECT_EQ(q_mgr.insert_order({101, 10500, 10, 10, BookSide::Bid, {4, 0}}).error,
              OrderQueueError::DuplicateOrderId);

    // Head, tail, and 1-based positions
    EXPECT_EQ(q_mgr.level_head(BookSide::Bid, 10500)->order_id, 101u);
    EXPECT_EQ(q_mgr.level_tail(BookSide::Bid, 10500)->order_id, 103u);
    EXPECT_EQ(q_mgr.queue_position(r1.handle), 1u);
    EXPECT_EQ(q_mgr.queue_position(r2.handle), 2u);
    EXPECT_EQ(q_mgr.queue_position(r3.handle), 3u);

    // M03.02 validation matches queue
    auto val = level_mgr.validate_level(BookSide::Bid, 10500);
    EXPECT_TRUE(val.valid);
    EXPECT_EQ(val.stored_quantity, 100u);
    EXPECT_EQ(val.stored_order_count, 3u);

    // Remove middle order -> positions update, relative order preserved
    ASSERT_TRUE(q_mgr.remove_order(r2.handle).ok());
    EXPECT_EQ(q_mgr.queue_position(r1.handle), 1u);
    EXPECT_EQ(q_mgr.queue_position(r3.handle), 2u);
    EXPECT_FALSE(q_mgr.queue_position(r2.handle).has_value());

    // Stale handle rejected even if order ID 102 is re-inserted
    EXPECT_EQ(q_mgr.remove_order(r2.handle).error, OrderQueueError::StaleHandle);
    auto r2_new = q_mgr.insert_order({102, 10500, 15, 15, BookSide::Bid, {5, 0}});
    ASSERT_TRUE(r2_new.ok());
    EXPECT_NE(r2_new.handle.generation, r2.handle.generation);
    EXPECT_EQ(q_mgr.remove_order(r2.handle).error, OrderQueueError::StaleHandle);
}

TEST(OrderQueueManagerTest, PartialFillPreservesPositionAndFullFillCleansUp) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager level_mgr(bids, asks);
    OrderQueueManager q_mgr(level_mgr);

    auto r1 = q_mgr.insert_order({201, 10600, 40, 40, BookSide::Ask, {1, 0}});
    auto r2 = q_mgr.insert_order({202, 10600, 60, 60, BookSide::Ask, {2, 0}});
    ASSERT_TRUE(r1.ok());
    ASSERT_TRUE(r2.ok());

    // Partial fill of head order: stays at position 1, order count stays 2
    ASSERT_TRUE(q_mgr.apply_fill(r1.handle, 15).ok());
    EXPECT_EQ(q_mgr.queue_position(r1.handle), 1u);
    EXPECT_EQ(q_mgr.find_order(r1.handle)->remaining_quantity, 25u);

    auto lvl = level_mgr.find_level(BookSide::Ask, 10600);
    ASSERT_TRUE(lvl.has_value());
    EXPECT_EQ(lvl->aggregate_quantity, 85u);
    EXPECT_EQ(lvl->order_count, 2u);

    // Full fill of head order: removed, r2 becomes head
    ASSERT_TRUE(q_mgr.apply_fill(r1.handle, 25).ok());
    EXPECT_EQ(q_mgr.level_head(BookSide::Ask, 10600)->order_id, 202u);
    EXPECT_EQ(q_mgr.queue_position(r2.handle), 1u);

    // Full fill of last order: level auto-cleaned up
    ASSERT_TRUE(q_mgr.apply_fill(r2.handle, 60).ok());
    EXPECT_FALSE(level_mgr.find_level(BookSide::Ask, 10600).has_value());
    EXPECT_TRUE(asks.empty());
    EXPECT_EQ(q_mgr.active_order_count(), 0u);
}
