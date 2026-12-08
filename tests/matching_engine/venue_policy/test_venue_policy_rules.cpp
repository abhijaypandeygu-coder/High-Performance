#include <gtest/gtest.h>

#include "matching_engine/venue_policy/venue_policy_engine.hpp"

using namespace lob::order_book::sides;
using namespace lob::matching_engine::venue_policy;

TEST(VenuePolicyRulesTest, JsonProfileLoadingAndAtomicActivation) {
    auto res_a = VenueProfileLoader::load_from_file("config/matching/venue_profile_sim_a.json");
    ASSERT_TRUE(res_a.ok) << res_a.error_message;
    EXPECT_EQ(res_a.profile.venue_id, "SIM_EXCHANGE_A");
    EXPECT_FALSE(res_a.profile.config_fingerprint.empty());

    // Invalid JSON rejected
    auto bad = VenueProfileLoader::parse_json_string(R"({"schema_version":1,"venue_id":"X","configuration_version":1,"matching":{"priority":"PRO_RATA"}})");
    EXPECT_FALSE(bad.ok);

    // Failed activation leaves active profile unchanged
    VenuePolicyEngine engine(res_a.profile);
    VenueProfile invalid_candidate = res_a.profile;
    invalid_candidate.venue_id.clear();
    std::string err;
    EXPECT_FALSE(engine.activate_profile(invalid_candidate, err));
    EXPECT_EQ(engine.active_profile().venue_id, "SIM_EXCHANGE_A");
}

TEST(VenuePolicyRulesTest, TifOrderTypeAndExpirationChecks) {
    auto res_b = VenueProfileLoader::load_from_file("config/matching/venue_profile_sim_b.json");
    ASSERT_TRUE(res_b.ok);
    VenuePolicyEngine engine(res_b.profile);

    // Unsupported order type (STOP)
    PolicyOrderContext stop_ctx{1, "AAPL", VenueOrderType::Stop, VenueTif::GTC, BookSide::Bid,
                                10000, 10, 100, std::nullopt, "REGULAR", {"ACC1", "T1", "S1"}};
    auto d1 = engine.validate_submission(stop_ctx);
    EXPECT_FALSE(d1.allowed());
    EXPECT_EQ(d1.reason_code, PolicyReasonCode::UnsupportedOrderType);

    // Unsupported TIF (FOK not in SIM_B)
    PolicyOrderContext fok_ctx{2, "AAPL", VenueOrderType::Limit, VenueTif::FOK, BookSide::Bid,
                               10000, 10, 100, std::nullopt, "REGULAR", {"ACC1", "T1", "S1"}};
    auto d2 = engine.validate_submission(fok_ctx);
    EXPECT_EQ(d2.reason_code, PolicyReasonCode::UnsupportedTif);

    // DAY expiration when session changes
    PolicyOrderContext day_ctx{3, "AAPL", VenueOrderType::Limit, VenueTif::DAY, BookSide::Bid,
                               10000, 10, 100, std::nullopt, "MORNING", {"ACC1", "T1", "S1"}};
    EXPECT_EQ(engine.check_expiration(day_ctx).action, PolicyDecisionAction::Expire);
}

TEST(VenuePolicyRulesTest, PriceBandAndStpActions) {
    auto res_a = VenueProfileLoader::load_from_file("config/matching/venue_profile_sim_a.json");
    ASSERT_TRUE(res_a.ok);
    VenuePolicyEngine engine(res_a.profile);

    // Reference 10000 +/- 10% -> [9000, 11000] inclusive
    EXPECT_TRUE(engine.validate_execution_price("AAPL", 9000, 1, 1).allowed());
    EXPECT_TRUE(engine.validate_execution_price("AAPL", 11000, 1, 1).allowed());
    EXPECT_EQ(engine.validate_execution_price("AAPL", 8999, 1, 1).reason_code,
              PolicyReasonCode::PriceBandLowerViolation);
    EXPECT_EQ(engine.validate_execution_price("AAPL", 11001, 1, 1).reason_code,
              PolicyReasonCode::PriceBandUpperViolation);

    // STP same account -> CancelAggressing
    PolicyOrderContext agg{10, "AAPL", VenueOrderType::Limit, VenueTif::GTC, BookSide::Bid,
                           10000, 50, 100, std::nullopt, "", {"ACC_1", "T1", "S1"}};
    PolicyOrderContext rest_same{11, "AAPL", VenueOrderType::Limit, VenueTif::GTC, BookSide::Ask,
                                 10000, 30, 50, std::nullopt, "", {"ACC_1", "T2", "S2"}};
    PolicyOrderContext rest_diff{12, "AAPL", VenueOrderType::Limit, VenueTif::GTC, BookSide::Ask,
                                 10000, 30, 50, std::nullopt, "", {"ACC_2", "T2", "S2"}};

    auto stp_hit = engine.evaluate_stp(agg, rest_same, 30);
    EXPECT_FALSE(stp_hit.allowed());
    EXPECT_EQ(stp_hit.action, PolicyDecisionAction::Cancel);
    EXPECT_EQ(stp_hit.stp_action, StpAction::CancelAggressing);
    EXPECT_EQ(stp_hit.prevented_quantity, 30u);

    auto stp_ok = engine.evaluate_stp(agg, rest_diff, 30);
    EXPECT_TRUE(stp_ok.allowed());
}
