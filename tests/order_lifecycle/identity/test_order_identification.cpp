#include <gtest/gtest.h>
#include <filesystem>
#include <limits>

#include "order_lifecycle/identity/order_identity_manager.hpp"

using namespace lob::order_lifecycle::identity;

TEST(OrderIdentificationTest, InternalIdGenerationClientValidationAndScopes) {
    OrderIdentityConfig cfg;
    cfg.client_scope = ClientNamespaceScope::PerAccount;
    cfg.missing_client_id_policy = MissingClientIdPolicy::Reject;
    OrderIdentityManager mgr(cfg);

    // Empty client ID rejected
    auto empty_res = mgr.register_order({"C1", "ACC1", "S1", "SES1", ""}, 100);
    EXPECT_FALSE(empty_res.ok);
    EXPECT_EQ(empty_res.error, IdentityErrorCode::EmptyClientOrderId);

    // Invalid characters rejected
    auto bad_chars = mgr.register_order({"C1", "ACC1", "S1", "SES1", "BAD ID!"}, 100);
    EXPECT_EQ(bad_chars.error, IdentityErrorCode::InvalidClientOrderId);

    // Valid registration
    auto r1 = mgr.register_order({"C1", "ACC1", "S1", "SES1", "ORD-001"}, 100);
    ASSERT_TRUE(r1.ok);
    EXPECT_EQ(r1.internal_id->value, 1u);

    // Duplicate in same account rejected
    auto dup = mgr.register_order({"C1", "ACC1", "S1", "SES1", "ORD-001"}, 101);
    EXPECT_EQ(dup.error, IdentityErrorCode::DuplicateClientOrderId);

    // Same client_order_id in different account succeeds
    auto r2 = mgr.register_order({"C1", "ACC2", "S1", "SES1", "ORD-001"}, 102);
    ASSERT_TRUE(r2.ok);
    EXPECT_EQ(r2.internal_id->value, 2u);

    // Overflow detection
    mgr.set_next_internal_id_for_test(std::numeric_limits<lob::order_book::core::OrderId>::max());
    auto max_res = mgr.register_order({"C1", "ACC3", "S1", "SES1", "ORD-MAX"}, 103);
    EXPECT_TRUE(max_res.ok);
    auto ovf_res = mgr.register_order({"C1", "ACC3", "S1", "SES1", "ORD-OVF"}, 104);
    EXPECT_FALSE(ovf_res.ok);
    EXPECT_EQ(ovf_res.error, IdentityErrorCode::InternalOrderIdExhausted);
}

TEST(OrderIdentificationTest, VenueMappingReusePolicyReplacementAndRecovery) {
    OrderIdentityConfig cfg;
    cfg.reuse_policy = ClientIdReusePolicy::ReuseAfterRetentionPeriod;
    cfg.retention_period_ns = 1000;
    OrderIdentityManager mgr(cfg);

    auto parent = mgr.register_order({"C1", "ACC1", "S1", "SES1", "P-1"}, 100);
    ASSERT_TRUE(parent.ok);
    auto child = mgr.register_order({"C1", "ACC1", "S1", "SES1", "CH-1"}, 110, parent.internal_id);
    ASSERT_TRUE(child.ok);
    EXPECT_EQ(mgr.children_of(*parent.internal_id).size(), 1u);

    // Venue acknowledgement mapping + idempotent repeat + conflict detection
    auto v1 = mgr.register_venue_id(*child.internal_id, {"SIM_A", "SES_1", "V-100", VenueIdStatus::Assigned, 120});
    ASSERT_TRUE(v1.ok);
    EXPECT_FALSE(v1.duplicate_exact);
    auto v1_dup = mgr.register_venue_id(*child.internal_id, {"SIM_A", "SES_1", "V-100", VenueIdStatus::Assigned, 120});
    EXPECT_TRUE(v1_dup.ok);
    EXPECT_TRUE(v1_dup.duplicate_exact);
    auto v_conflict = mgr.register_venue_id(*parent.internal_id, {"SIM_A", "SES_1", "V-100", VenueIdStatus::Assigned, 121});
    EXPECT_FALSE(v_conflict.ok);
    EXPECT_EQ(v_conflict.error, IdentityErrorCode::DuplicateVenueOrderId);

    // Replacement links to original and increments generation
    auto rep = mgr.register_replacement(*child.internal_id, {"C1", "ACC1", "S1", "SES1", "CH-1-REP"}, 130);
    ASSERT_TRUE(rep.ok);
    auto rep_rec = mgr.find_by_internal_id(*rep.internal_id);
    ASSERT_TRUE(rep_rec.has_value());
    EXPECT_EQ(rep_rec->original_internal_id, child.internal_id);
    EXPECT_EQ(rep_rec->generation, 2u);

    // Retention-based reuse
    ASSERT_TRUE(mgr.mark_terminal(*child.internal_id, 200).ok);
    EXPECT_EQ(mgr.register_order({"C1", "ACC1", "S1", "SES1", "CH-1"}, 500).error,
              IdentityErrorCode::IdentifierReuseNotAllowed);
    EXPECT_TRUE(mgr.register_order({"C1", "ACC1", "S1", "SES1", "CH-1"}, 1200).ok);

    // Persistence & recovery
    const auto tmp = std::filesystem::temp_directory_path() / "lob_m0501_test";
    std::filesystem::create_directories(tmp);
    const auto snap_path = tmp / "identity_snap.json";
    ASSERT_TRUE(mgr.save_snapshot(snap_path).ok);

    OrderIdentityManager restored(cfg);
    ASSERT_TRUE(restored.load_snapshot(snap_path).ok);
    EXPECT_EQ(restored.next_internal_id(), mgr.next_internal_id());
    EXPECT_EQ(restored.active_identity_count(), mgr.active_identity_count());
    std::filesystem::remove_all(tmp);
}
