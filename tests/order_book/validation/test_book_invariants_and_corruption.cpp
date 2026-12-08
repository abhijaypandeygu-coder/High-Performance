#include <gtest/gtest.h>
#include <limits>

#include "order_book/levels/price_level_manager.hpp"
#include "order_book/queues/order_queue_manager.hpp"
#include "order_book/validation/book_invariant_validator.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::validation;

TEST(BookInvariantsTest, ValidEmptyAndPopulatedBookPasses) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookInvariantValidator validator;

    // Empty book is valid
    auto empty_res = validator.validate_full(bids, asks, q_mgr, 0, "AAPL");
    EXPECT_TRUE(empty_res.valid);
    EXPECT_EQ(empty_res.checks_failed, 0u);

    auto h1 = q_mgr.insert_order({1, 10500, 50, 50, BookSide::Bid, {1, 0}}).handle;
    auto h2 = q_mgr.insert_order({2, 10500, 30, 30, BookSide::Bid, {2, 0}}).handle;
    auto h3 = q_mgr.insert_order({3, 10600, 40, 40, BookSide::Ask, {3, 0}}).handle;
    (void)h2;
    (void)h3;

    auto full_res = validator.validate_full(bids, asks, q_mgr, 3, "AAPL");
    EXPECT_TRUE(full_res.valid);
    EXPECT_EQ(full_res.checks_failed, 0u);

    EXPECT_TRUE(validator.validate_level(bids, asks, BookSide::Bid, 10500, 3, "AAPL").valid);
    EXPECT_TRUE(validator.validate_order(q_mgr, h1, 3, "AAPL").valid);
}

TEST(BookInvariantsTest, DetectsEmptyActiveLevelAndAggregateMismatch) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookInvariantValidator validator;

    // Empty active level (no queue, 0 qty, 0 count)
    ASSERT_TRUE(lvl_mgr.create_level(BookSide::Bid, 10500).ok());
    auto res1 = validator.validate_full(bids, asks, q_mgr, 1, "AAPL");
    EXPECT_FALSE(res1.valid);
    ASSERT_FALSE(res1.issues.empty());
    EXPECT_EQ(res1.issues.front().invariant_id, InvariantId::EmptyActivePriceLevel);

    // Level with queue but mismatched aggregate quantity
    auto q = std::make_shared<OrderQueue>(BookSide::Ask, 10600);
    ASSERT_TRUE(q->push_back({10, 10600, 25, 25, BookSide::Ask, {1, 0}}) == OrderQueueError::None);
    ASSERT_TRUE(lvl_mgr.create_level(BookSide::Ask, 10600, q).ok());
    ASSERT_TRUE(lvl_mgr.add_order_contribution(BookSide::Ask, 10600, 100).ok()); // stored 100 vs queue 25

    auto res2 = validator.validate_level(bids, asks, BookSide::Ask, 10600, 2, "AAPL");
    EXPECT_FALSE(res2.valid);
    bool found_agg_mismatch = false;
    for (const auto& issue : res2.issues) {
        if (issue.invariant_id == InvariantId::AggregateDepthMismatch) {
            found_agg_mismatch = true;
        }
    }
    EXPECT_TRUE(found_agg_mismatch);
}

TEST(BookInvariantsTest, DetectsStaleHandleAndFifoPriorityViolation) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookInvariantValidator validator;

    auto h1 = q_mgr.insert_order({1, 10500, 50, 50, BookSide::Bid, {10, 0}}).handle;
    ASSERT_TRUE(q_mgr.remove_order(h1).ok());

    auto stale_res = validator.validate_order(q_mgr, h1, 2, "AAPL");
    EXPECT_FALSE(stale_res.valid);
    EXPECT_EQ(stale_res.issues.front().invariant_id, InvariantId::InvalidOrderReference);

    // Priority violation (order 2 has lower priority sequence than order 1)
    ASSERT_TRUE(q_mgr.insert_order({1, 10500, 50, 50, BookSide::Bid, {20, 0}}).ok());
    ASSERT_TRUE(q_mgr.insert_order({2, 10500, 50, 50, BookSide::Bid, {10, 0}}).ok());
    auto prio_res = validator.validate_full(bids, asks, q_mgr, 4, "AAPL");
    EXPECT_FALSE(prio_res.valid);
    bool found_prio = false;
    for (const auto& issue : prio_res.issues) {
        if (issue.invariant_id == InvariantId::FifoPriorityViolation) {
            found_prio = true;
        }
    }
    EXPECT_TRUE(found_prio);
}

TEST(BookInvariantsPolicyTest, ValidationModeScheduling) {
    InvariantValidationPolicy disabled{InvariantValidationMode::Disabled, 10, true, true, true};
    EXPECT_FALSE(BookInvariantValidator::should_validate_on_mutation(disabled, 10));

    InvariantValidationPolicy targeted{InvariantValidationMode::Targeted, 10, true, true, true};
    EXPECT_TRUE(BookInvariantValidator::should_validate_on_mutation(targeted, 1));

    InvariantValidationPolicy periodic{InvariantValidationMode::Periodic, 5, true, true, true};
    EXPECT_FALSE(BookInvariantValidator::should_validate_on_mutation(periodic, 4));
    EXPECT_TRUE(BookInvariantValidator::should_validate_on_mutation(periodic, 5));
    EXPECT_TRUE(BookInvariantValidator::should_validate_on_mutation(periodic, 10));
}
