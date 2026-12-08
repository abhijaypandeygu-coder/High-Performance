#include <gtest/gtest.h>
#include <limits>
#include <vector>

#include "order_book/sides/ask_side.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;

TEST(AskSideTest, EmptyInitialization) {
    AskSide asks;
    EXPECT_TRUE(asks.empty());
    EXPECT_EQ(asks.level_count(), 0u);
    EXPECT_FALSE(asks.best_ask().has_value());
    EXPECT_FALSE(asks.contains(10600));
    EXPECT_EQ(asks.find_level(10600), nullptr);
    EXPECT_EQ(asks.side(), BookSide::Ask);
}

TEST(AskSideTest, SingleAndMultipleInsertionsMaintainAscendingOrder) {
    AskSide asks;
    EXPECT_EQ(asks.insert_level(11000), SideOperationStatus::Success);
    EXPECT_EQ(asks.insert_level(10600), SideOperationStatus::Success);
    EXPECT_EQ(asks.insert_level(10800), SideOperationStatus::Success);
    EXPECT_EQ(asks.insert_level(10700), SideOperationStatus::Success);
    EXPECT_EQ(asks.insert_level(10900), SideOperationStatus::Success);

    EXPECT_FALSE(asks.empty());
    EXPECT_EQ(asks.level_count(), 5u);
    ASSERT_TRUE(asks.best_ask().has_value());
    EXPECT_EQ(*asks.best_ask(), 10600);

    std::vector<PriceTick> expected{10600, 10700, 10800, 10900, 11000};
    std::vector<PriceTick> actual;
    for (const auto& [price, level] : asks) {
        EXPECT_EQ(price, level.price);
        actual.push_back(price);
    }
    EXPECT_EQ(actual, expected);
}

TEST(AskSideTest, DuplicateInsertionIsRejectedWithoutOverwrite) {
    AskSide asks;
    EXPECT_EQ(asks.insert_level(10600), SideOperationStatus::Success);
    EXPECT_EQ(asks.insert_level(10600), SideOperationStatus::DuplicateLevel);
    EXPECT_EQ(asks.level_count(), 1u);
}

TEST(AskSideTest, RemoveBestAndNonBestAndFinalLevel) {
    AskSide asks;
    asks.insert_level(100);
    asks.insert_level(200);
    asks.insert_level(300);

    // Remove non-best
    EXPECT_EQ(asks.remove_level(200), SideOperationStatus::Success);
    EXPECT_FALSE(asks.contains(200));
    EXPECT_EQ(*asks.best_ask(), 100);

    // Remove best
    EXPECT_EQ(asks.remove_level(100), SideOperationStatus::Success);
    EXPECT_EQ(*asks.best_ask(), 300);

    // Remove missing
    EXPECT_EQ(asks.remove_level(999), SideOperationStatus::LevelNotFound);

    // Remove final
    EXPECT_EQ(asks.remove_level(300), SideOperationStatus::Success);
    EXPECT_TRUE(asks.empty());
    EXPECT_FALSE(asks.best_ask().has_value());
    EXPECT_EQ(asks.remove_level(300), SideOperationStatus::LevelNotFound);
}

TEST(AskSideTest, EdgeCasesZeroNegativeAndExtremes) {
    AskSide asks;
    const auto min_tick = std::numeric_limits<PriceTick>::min();
    const auto max_tick = std::numeric_limits<PriceTick>::max();

    EXPECT_EQ(asks.insert_level(0), SideOperationStatus::Success);
    EXPECT_EQ(asks.insert_level(-500), SideOperationStatus::Success);
    EXPECT_EQ(asks.insert_level(min_tick), SideOperationStatus::Success);
    EXPECT_EQ(asks.insert_level(max_tick), SideOperationStatus::Success);

    EXPECT_EQ(*asks.best_ask(), min_tick);
    EXPECT_TRUE(asks.contains(0));
    EXPECT_TRUE(asks.contains(-500));
    EXPECT_TRUE(asks.contains(max_tick));
}
