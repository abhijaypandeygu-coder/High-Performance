#include <gtest/gtest.h>
#include <limits>

#include "order_book/levels/price_level_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;

TEST(PriceLevelLifecycleTest, CreateFindDeleteAndBestPriceUpdate) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager mgr(bids, asks);

    EXPECT_TRUE(mgr.create_level(BookSide::Bid, 10500).ok());
    EXPECT_TRUE(mgr.create_level(BookSide::Bid, 10400).ok());
    EXPECT_TRUE(mgr.create_level(BookSide::Ask, 10600).ok());

    // Duplicate rejected
    EXPECT_EQ(mgr.create_level(BookSide::Bid, 10500).error, PriceLevelError::LevelAlreadyExists);

    auto view = mgr.find_level(BookSide::Bid, 10500);
    ASSERT_TRUE(view.has_value());
    EXPECT_EQ(view->aggregate_quantity, 0u);
    EXPECT_EQ(view->order_count, 0u);
    EXPECT_EQ(bids.best_bid(), 10500);
    EXPECT_EQ(asks.best_ask(), 10600);

    // Delete best bid -> best bid updates to 10400, ask untouched
    EXPECT_TRUE(mgr.delete_level(BookSide::Bid, 10500).ok());
    EXPECT_EQ(bids.best_bid(), 10400);
    EXPECT_EQ(asks.best_ask(), 10600);

    // Delete missing -> LevelNotFound
    EXPECT_EQ(mgr.delete_level(BookSide::Bid, 10500).error, PriceLevelError::LevelNotFound);
}

TEST(PriceLevelModificationTest, AddPartialFillCancelAndAutoCleanup) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager mgr(bids, asks);

    ASSERT_TRUE(mgr.create_level(BookSide::Bid, 10500).ok());
    ASSERT_TRUE(mgr.add_order_contribution(BookSide::Bid, 10500, 40).ok());
    ASSERT_TRUE(mgr.add_order_contribution(BookSide::Bid, 10500, 30).ok());

    auto v1 = mgr.find_level(BookSide::Bid, 10500);
    ASSERT_TRUE(v1.has_value());
    EXPECT_EQ(v1->aggregate_quantity, 70u);
    EXPECT_EQ(v1->order_count, 2u);

    // Partial fill of 10: qty decreases, order_count unchanged
    ASSERT_TRUE(mgr.apply_partial_fill(BookSide::Bid, 10500, 10).ok());
    auto v2 = mgr.find_level(BookSide::Bid, 10500);
    ASSERT_TRUE(v2.has_value());
    EXPECT_EQ(v2->aggregate_quantity, 60u);
    EXPECT_EQ(v2->order_count, 2u);

    // Non-empty level cannot be deleted normally
    EXPECT_EQ(mgr.delete_level(BookSide::Bid, 10500).error, PriceLevelError::LevelNotEmpty);

    // Remove first order (remaining 30) -> 1 order left
    ASSERT_TRUE(mgr.remove_order_contribution(BookSide::Bid, 10500, 30, true).ok());
    auto v3 = mgr.find_level(BookSide::Bid, 10500);
    ASSERT_TRUE(v3.has_value());
    EXPECT_EQ(v3->aggregate_quantity, 30u);
    EXPECT_EQ(v3->order_count, 1u);

    // Remove final order (remaining 30) -> auto-cleaned up
    ASSERT_TRUE(mgr.remove_order_contribution(BookSide::Bid, 10500, 30, true).ok());
    EXPECT_FALSE(mgr.find_level(BookSide::Bid, 10500).has_value());
    EXPECT_TRUE(bids.empty());
}

TEST(PriceLevelModificationTest, OverflowAndUnderflowProtection) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager mgr(bids, asks);

    ASSERT_TRUE(mgr.create_level(BookSide::Ask, 10600).ok());
    ASSERT_TRUE(mgr.add_order_contribution(BookSide::Ask, 10600, std::numeric_limits<Quantity>::max() - 5).ok());
    EXPECT_EQ(mgr.add_order_contribution(BookSide::Ask, 10600, 10).error, PriceLevelError::QuantityOverflow);

    EXPECT_EQ(mgr.apply_partial_fill(BookSide::Ask, 10600, std::numeric_limits<Quantity>::max()).error,
              PriceLevelError::QuantityUnderflow);
}
