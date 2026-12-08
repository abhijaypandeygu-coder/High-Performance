#include <gtest/gtest.h>
#include <limits>
#include <vector>

#include "order_book/sides/bid_side.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;

TEST(BidSideTest, EmptyInitialization) {
    BidSide bids;
    EXPECT_TRUE(bids.empty());
    EXPECT_EQ(bids.level_count(), 0u);
    EXPECT_FALSE(bids.best_bid().has_value());
    EXPECT_FALSE(bids.contains(10000));
    EXPECT_EQ(bids.find_level(10000), nullptr);
    EXPECT_EQ(bids.side(), BookSide::Bid);
}

TEST(BidSideTest, SingleAndMultipleInsertionsMaintainDescendingOrder) {
    BidSide bids;
    EXPECT_EQ(bids.insert_level(10100), SideOperationStatus::Success);
    EXPECT_EQ(bids.insert_level(10500), SideOperationStatus::Success);
    EXPECT_EQ(bids.insert_level(10300), SideOperationStatus::Success);
    EXPECT_EQ(bids.insert_level(10200), SideOperationStatus::Success);
    EXPECT_EQ(bids.insert_level(10400), SideOperationStatus::Success);

    EXPECT_FALSE(bids.empty());
    EXPECT_EQ(bids.level_count(), 5u);
    ASSERT_TRUE(bids.best_bid().has_value());
    EXPECT_EQ(*bids.best_bid(), 10500);

    std::vector<PriceTick> expected{10500, 10400, 10300, 10200, 10100};
    std::vector<PriceTick> actual;
    for (const auto& [price, level] : bids) {
        EXPECT_EQ(price, level.price);
        actual.push_back(price);
    }
    EXPECT_EQ(actual, expected);
}

TEST(BidSideTest, DuplicateInsertionIsRejectedWithoutOverwrite) {
    BidSide bids;
    EXPECT_EQ(bids.insert_level(10000), SideOperationStatus::Success);
    EXPECT_EQ(bids.insert_level(10000), SideOperationStatus::DuplicateLevel);
    EXPECT_EQ(bids.level_count(), 1u);
}

TEST(BidSideTest, RemoveBestAndNonBestAndFinalLevel) {
    BidSide bids;
    bids.insert_level(100);
    bids.insert_level(200);
    bids.insert_level(300);

    // Remove non-best
    EXPECT_EQ(bids.remove_level(200), SideOperationStatus::Success);
    EXPECT_FALSE(bids.contains(200));
    EXPECT_EQ(*bids.best_bid(), 300);

    // Remove best
    EXPECT_EQ(bids.remove_level(300), SideOperationStatus::Success);
    EXPECT_EQ(*bids.best_bid(), 100);

    // Remove missing
    EXPECT_EQ(bids.remove_level(999), SideOperationStatus::LevelNotFound);

    // Remove final
    EXPECT_EQ(bids.remove_level(100), SideOperationStatus::Success);
    EXPECT_TRUE(bids.empty());
    EXPECT_FALSE(bids.best_bid().has_value());
    EXPECT_EQ(bids.remove_level(100), SideOperationStatus::LevelNotFound);
}

TEST(BidSideTest, EdgeCasesZeroNegativeAndExtremes) {
    BidSide bids;
    const auto min_tick = std::numeric_limits<PriceTick>::min();
    const auto max_tick = std::numeric_limits<PriceTick>::max();

    EXPECT_EQ(bids.insert_level(0), SideOperationStatus::Success);
    EXPECT_EQ(bids.insert_level(-500), SideOperationStatus::Success);
    EXPECT_EQ(bids.insert_level(min_tick), SideOperationStatus::Success);
    EXPECT_EQ(bids.insert_level(max_tick), SideOperationStatus::Success);

    EXPECT_EQ(*bids.best_bid(), max_tick);
    EXPECT_TRUE(bids.contains(0));
    EXPECT_TRUE(bids.contains(-500));
    EXPECT_TRUE(bids.contains(min_tick));
}
