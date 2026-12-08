#include <gtest/gtest.h>

#include "order_book/sides/ask_side.hpp"
#include "order_book/sides/bid_side.hpp"

using namespace lob::order_book::sides;

TEST(SideIndependenceTest, EmptyAndPopulatedCombinations) {
    BidSide bids;
    AskSide asks;

    // Both empty
    EXPECT_FALSE(bids.best_bid().has_value());
    EXPECT_FALSE(asks.best_ask().has_value());

    // Only bids populated
    bids.insert_level(10000);
    bids.insert_level(10100);
    EXPECT_EQ(bids.best_bid(), 10100);
    EXPECT_FALSE(asks.best_ask().has_value());

    // Both populated
    asks.insert_level(10200);
    asks.insert_level(10300);
    EXPECT_EQ(bids.best_bid(), 10100);
    EXPECT_EQ(asks.best_ask(), 10200);

    // Clearing bids does not affect asks
    bids.clear();
    EXPECT_TRUE(bids.empty());
    EXPECT_FALSE(bids.best_bid().has_value());
    EXPECT_EQ(asks.level_count(), 2u);
    EXPECT_EQ(asks.best_ask(), 10200);

    // Repopulate bids and clear asks
    bids.insert_level(9900);
    asks.clear();
    EXPECT_TRUE(asks.empty());
    EXPECT_FALSE(asks.best_ask().has_value());
    EXPECT_EQ(bids.best_bid(), 9900);
}
