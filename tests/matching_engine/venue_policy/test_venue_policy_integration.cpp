#include <gtest/gtest.h>

#include "matching_engine/limit_order_matching/limit_order_matcher.hpp"
#include "matching_engine/trade_generation/trade_generator.hpp"
#include "matching_engine/venue_policy/venue_policy_engine.hpp"
#include "order_book/levels/price_level_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::snapshot;
using namespace lob::matching_engine::limit_order_matching;
using namespace lob::matching_engine::trade_generation;
using namespace lob::matching_engine::venue_policy;

TEST(VenuePolicyIntegrationTest, StpPreventsSelfTradeWithZeroTradesGenerated) {
    auto prof = VenueProfileLoader::load_from_file("config/matching/venue_profile_sim_a.json");
    ASSERT_TRUE(prof.ok);
    VenuePolicyEngine policy(prof.profile);

    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    LimitOrderMatcher matcher;
    InMemoryTradeEventSink sink;
    TradeGenerator trade_gen("STP_RUN", &sink, true);

    // Resting ask from ACC_1
    PolicyOrderContext rest_ctx{1, "AAPL", VenueOrderType::Limit, VenueTif::GTC, BookSide::Ask,
                                10000, 50, 100, std::nullopt, "", {"ACC_1", "T1", "S1"}};
    ASSERT_TRUE(policy.validate_submission(rest_ctx).allowed());
    ASSERT_TRUE(matcher.match({1, "AAPL", BookSide::Ask, 10000, 50, TimeInForce::GTC, 1, 1},
                              bids, asks, q_mgr, ver_mgr).rested);

    // Incoming bid from ACC_1 -> blocked by STP before matching/trade generation
    PolicyOrderContext agg_ctx{2, "AAPL", VenueOrderType::Limit, VenueTif::GTC, BookSide::Bid,
                               10000, 50, 101, std::nullopt, "", {"ACC_1", "T2", "S1"}};
    ASSERT_TRUE(policy.validate_submission(agg_ctx).allowed());

    auto head = q_mgr.level_head(BookSide::Ask, 10000);
    ASSERT_TRUE(head.has_value());
    auto stp_dec = policy.evaluate_stp(agg_ctx, rest_ctx, 50);
    EXPECT_FALSE(stp_dec.allowed());
    EXPECT_EQ(stp_dec.reason_code, PolicyReasonCode::SelfTradePrevented);
    EXPECT_EQ(trade_gen.trade_count(), 0u);
    EXPECT_EQ(sink.events().size(), 0u);
}
