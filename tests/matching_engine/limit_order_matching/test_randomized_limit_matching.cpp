#include <gtest/gtest.h>
#include <random>

#include "matching_engine/limit_order_matching/limit_order_matcher.hpp"
#include "order_book/levels/price_level_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::snapshot;
using namespace lob::order_book::validation;
using namespace lob::matching_engine::limit_order_matching;

TEST(RandomizedLimitMatchingTest, DeterministicSequencePreservesPriceProtectionAndInvariants) {
    constexpr std::uint64_t kSeed = 2026120804ULL;
    std::mt19937_64 rng(kSeed);
    std::uniform_int_distribution<PriceTick> price_dist(990, 1010);
    std::uniform_int_distribution<Quantity> qty_dist(1, 50);
    std::uniform_int_distribution<int> tif_dist(0, 5); // mostly GTC, some IOC/FOK

    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    LimitOrderMatcher matcher(InvariantValidationPolicy{
        InvariantValidationMode::Periodic, 25, true, true, true});

    for (OrderId id = 1; id <= 1000; ++id) {
        const BookSide side = (rng() % 2 == 0) ? BookSide::Bid : BookSide::Ask;
        const PriceTick limit_p = price_dist(rng);
        const Quantity qty = qty_dist(rng);
        const int t = tif_dist(rng);
        const TimeInForce tif = (t == 0) ? TimeInForce::IOC
                              : (t == 1) ? TimeInForce::FOK
                                         : TimeInForce::GTC;

        auto res = matcher.match(
            {id, "INST", side, limit_p, qty, tif, 1, id},
            bids, asks, q_mgr, ver_mgr);
        ASSERT_TRUE(res.ok()) << "Failed at order_id=" << id << ": " << res.error_message;
        EXPECT_EQ(res.executed_quantity + res.residual_quantity, qty);

        for (const auto& fill : res.fills) {
            if (side == BookSide::Bid) {
                EXPECT_LE(fill.execution_price, limit_p);
            } else {
                EXPECT_GE(fill.execution_price, limit_p);
            }
        }
    }

    BookInvariantValidator validator;
    auto final_val = validator.validate_full(bids, asks, q_mgr, ver_mgr.current_version(), "INST");
    EXPECT_TRUE(final_val.valid);
    EXPECT_EQ(final_val.checks_failed, 0u);
}
