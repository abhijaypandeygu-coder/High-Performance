#include <gtest/gtest.h>
#include <algorithm>
#include <random>
#include <set>

#include "order_book/sides/ask_side.hpp"
#include "order_book/sides/bid_side.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;

TEST(SidePropertiesTest, RandomizedBidAndAskMatchReferenceModel) {
    constexpr std::uint64_t kSeed = 20261205ULL;
    std::mt19937_64 rng(kSeed);
    std::uniform_int_distribution<PriceTick> price_dist(-500, 500);
    std::uniform_int_distribution<int> op_dist(0, 2); // 0,1 = insert, 2 = remove

    BidSide bids;
    AskSide asks;
    std::set<PriceTick> ref_bids;
    std::set<PriceTick> ref_asks;

    for (int step = 0; step < 5000; ++step) {
        const PriceTick p = price_dist(rng);
        if (op_dist(rng) < 2) {
            const auto b_status = bids.insert_level(p);
            const bool ref_b_ins = ref_bids.insert(p).second;
            EXPECT_EQ(b_status == SideOperationStatus::Success, ref_b_ins);

            const auto a_status = asks.insert_level(p);
            const bool ref_a_ins = ref_asks.insert(p).second;
            EXPECT_EQ(a_status == SideOperationStatus::Success, ref_a_ins);
        } else {
            const auto b_status = bids.remove_level(p);
            const bool ref_b_rem = ref_bids.erase(p) > 0;
            EXPECT_EQ(b_status == SideOperationStatus::Success, ref_b_rem);

            const auto a_status = asks.remove_level(p);
            const bool ref_a_rem = ref_asks.erase(p) > 0;
            EXPECT_EQ(a_status == SideOperationStatus::Success, ref_a_rem);
        }

        ASSERT_EQ(bids.level_count(), ref_bids.size());
        ASSERT_EQ(asks.level_count(), ref_asks.size());

        if (ref_bids.empty()) {
            EXPECT_FALSE(bids.best_bid().has_value());
        } else {
            EXPECT_EQ(bids.best_bid(), *ref_bids.rbegin());
        }

        if (ref_asks.empty()) {
            EXPECT_FALSE(asks.best_ask().has_value());
        } else {
            EXPECT_EQ(asks.best_ask(), *ref_asks.begin());
        }
    }

    // Verify full-side ordering invariants at end
    PriceTick prev_bid = std::numeric_limits<PriceTick>::max();
    bool first_bid = true;
    for (const auto& [price, _] : bids) {
        if (!first_bid) {
            EXPECT_LT(price, prev_bid);
        }
        prev_bid = price;
        first_bid = false;
    }

    PriceTick prev_ask = std::numeric_limits<PriceTick>::min();
    bool first_ask = true;
    for (const auto& [price, _] : asks) {
        if (!first_ask) {
            EXPECT_GT(price, prev_ask);
        }
        prev_ask = price;
        first_ask = false;
    }
}
