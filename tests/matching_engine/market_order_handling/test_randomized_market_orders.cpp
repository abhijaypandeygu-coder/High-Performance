#include <gtest/gtest.h>
#include <random>

#include "matching_engine/limit_order_matching/limit_order_matcher.hpp"
#include "matching_engine/market_order_handling/market_order_handler.hpp"
#include "order_book/levels/price_level_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::snapshot;
using namespace lob::order_book::validation;
using namespace lob::matching_engine::limit_order_matching;
using namespace lob::matching_engine::market_order_handling;

TEST(RandomizedMarketOrderTest, DeterministicMixedLimitAndMarketOrdersPreserveInvariants) {
    constexpr std::uint64_t kSeed = 2026120902ULL;
    std::mt19937_64 rng(kSeed);
    std::uniform_int_distribution<PriceTick> price_dist(990, 1010);
    std::uniform_int_distribution<Quantity> qty_dist(1, 50);

    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    LimitOrderMatcher limit_matcher;
    MarketOrderHandler mkt_handler(InvariantValidationPolicy{
        InvariantValidationMode::Periodic, 20, true, true, true});

    for (OrderId id = 1; id <= 1000; ++id) {
        const BookSide side = (rng() % 2 == 0) ? BookSide::Bid : BookSide::Ask;
        const Quantity qty = qty_dist(rng);

        if ((rng() % 3) != 0) {
            auto lres = limit_matcher.match(
                {id, "INST", side, price_dist(rng), qty, TimeInForce::GTC, 1, id},
                bids, asks, q_mgr, ver_mgr);
            ASSERT_TRUE(lres.ok());
        } else {
            auto mres = mkt_handler.execute(
                {id, "INST", side, qty, RemainderDecision::CancelRemainder, id, "sim"},
                bids, asks, q_mgr, ver_mgr);
            ASSERT_TRUE(mres.ok());
            EXPECT_EQ(mres.executed_quantity + mres.remaining_quantity, qty);
        }
    }

    BookInvariantValidator validator;
    auto val = validator.validate_full(bids, asks, q_mgr, ver_mgr.current_version(), "INST");
    EXPECT_TRUE(val.valid);
    EXPECT_EQ(val.checks_failed, 0u);
}
