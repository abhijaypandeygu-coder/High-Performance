#include <gtest/gtest.h>
#include <random>
#include <unordered_set>

#include "order_lifecycle/identity/order_identity_manager.hpp"

using namespace lob::order_lifecycle::identity;

TEST(RandomizedIdentityTest, UniqueInternalIdsAndConsistentMappings) {
    constexpr std::uint64_t kSeed = 20261209051ULL;
    std::mt19937_64 rng(kSeed);

    OrderIdentityConfig cfg;
    cfg.missing_client_id_policy = MissingClientIdPolicy::GenerateGatewayId;
    OrderIdentityManager mgr(cfg);
    std::unordered_set<lob::order_book::core::OrderId> seen_ids;

    for (int i = 1; i <= 500; ++i) {
        const std::string cid_val = (rng() % 5 == 0) ? "" : ("CID_" + std::to_string(i));
        auto res = mgr.register_order({"C1", "ACC_" + std::to_string(i % 4), "S1", "SES1", cid_val}, i * 10);
        ASSERT_TRUE(res.ok);
        EXPECT_TRUE(seen_ids.insert(res.internal_id->value).second);

        auto vres = mgr.register_venue_id(*res.internal_id, {"SIM", "SES1", "V_" + std::to_string(i), VenueIdStatus::Assigned, i * 10 + 1});
        ASSERT_TRUE(vres.ok);
        EXPECT_EQ(mgr.resolve_venue_id("SIM", "SES1", "V_" + std::to_string(i)), res.internal_id);
    }
    EXPECT_EQ(mgr.active_identity_count(), 500u);
}
