#include <gtest/gtest.h>

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "ingestion/sequence_integrity/incomplete_interval_tracker.hpp"
#include "ingestion/sequence_integrity/recovery_marker_manager.hpp"

namespace lob::ingestion::sequence_integrity {
namespace {

SequenceScopeKey make_scope(const std::string& inst = "AAPL") {
    SequenceScopeKey key;
    key.source_id = "itch_feed";
    key.instrument_id = inst;
    return key;
}

SequenceGap make_gap(
    const std::string& gap_id,
    std::uint64_t expected_start,
    std::uint64_t observed) {
    SequenceGap gap;
    gap.gap_id = gap_id;
    gap.expected_start_sequence = expected_start;
    gap.observed_sequence = observed;
    gap.missing_count = observed > expected_start ? (observed - expected_start) : 0;
    gap.classification = GapClassification::BurstMissing;
    gap.status = GapStatus::Open;
    gap.severity = GapSeverity::Warning;
    return gap;
}

TEST(RecoveryMarkerManagerTest, SupportsAll13MarkerTypesAndPreservesAuditHistory) {
    RecoveryManagerConfig cfg;
    cfg.require_verified_recovery = false;
    RecoveryMarkerManager mgr(cfg);
    const auto scope = make_scope();

    const std::vector<RecoveryMarkerType> all_types = {
        RecoveryMarkerType::SnapshotStart,
        RecoveryMarkerType::SnapshotEnd,
        RecoveryMarkerType::SnapshotBoundary,
        RecoveryMarkerType::ReplayStart,
        RecoveryMarkerType::ReplayEnd,
        RecoveryMarkerType::GapFillStart,
        RecoveryMarkerType::GapFillEnd,
        RecoveryMarkerType::StreamReset,
        RecoveryMarkerType::SequenceReset,
        RecoveryMarkerType::SessionStart,
        RecoveryMarkerType::SessionEnd,
        RecoveryMarkerType::ResyncComplete,
        RecoveryMarkerType::ManualIntervention
    };

    ASSERT_EQ(all_types.size(), 13u);
    std::int64_t ts = 1000;
    for (const auto type : all_types) {
        RecoveryMarker marker;
        marker.type = type;
        marker.timestamp_ns = ts;
        ts += 100;
        mgr.record_marker(scope, marker);
    }

    EXPECT_EQ(mgr.total_markers_recorded(), 13u);
    EXPECT_EQ(mgr.audit_history().size(), 13u);
    EXPECT_EQ(mgr.markers_for_scope(scope).size(), 13u);
}

TEST(RecoveryMarkerManagerTest, VerifiedRecoveryByMissingSequencesReconciled) {
    RecoveryManagerConfig cfg;
    cfg.require_verified_recovery = true;
    RecoveryMarkerManager mgr(cfg);
    const auto scope = make_scope();

    mgr.register_gap(scope, make_gap("gap-1", 101, 106)); // missing 101..105

    RecoveryMarker start_marker;
    start_marker.type = RecoveryMarkerType::GapFillStart;
    start_marker.timestamp_ns = 1000;
    const auto start_res = mgr.record_marker(scope, start_marker);
    EXPECT_EQ(start_res.scope_status, RecoveryStatus::InProgress);
    EXPECT_EQ(mgr.scope_status(scope), RecoveryStatus::InProgress);

    // Partial reconciliation (101..103) leaves gap PartiallyRecovered.
    RecoveryMarker partial_marker;
    partial_marker.type = RecoveryMarkerType::GapFillEnd;
    partial_marker.start_sequence = 101;
    partial_marker.end_sequence = 103;
    partial_marker.timestamp_ns = 1500;
    RecoveryVerificationContext partial_ctx;
    partial_ctx.missing_sequences_reconciled = true;
    const auto partial_res = mgr.record_marker(scope, partial_marker, partial_ctx);
    EXPECT_EQ(partial_res.scope_status, RecoveryStatus::Partial);
    ASSERT_EQ(partial_res.partially_recovered_gap_ids.size(), 1u);
    EXPECT_EQ(mgr.get_gap("gap-1")->status, GapStatus::PartiallyRecovered);

    // Full reconciliation (101..105) marks gap Recovered.
    RecoveryMarker end_marker;
    end_marker.type = RecoveryMarkerType::GapFillEnd;
    end_marker.start_sequence = 101;
    end_marker.end_sequence = 105;
    end_marker.timestamp_ns = 2000;
    RecoveryVerificationContext full_ctx;
    full_ctx.missing_sequences_reconciled = true;
    const auto full_res = mgr.record_marker(scope, end_marker, full_ctx);
    EXPECT_TRUE(full_res.verified);
    EXPECT_EQ(full_res.verification_method, RecoveryVerificationMethod::MissingSequencesReconciled);
    EXPECT_EQ(full_res.scope_status, RecoveryStatus::Succeeded);
    ASSERT_EQ(full_res.recovered_gap_ids.size(), 1u);
    EXPECT_EQ(full_res.recovered_gap_ids[0], "gap-1");
    EXPECT_EQ(mgr.get_gap("gap-1")->status, GapStatus::Recovered);
    EXPECT_EQ(mgr.get_gap("gap-1")->closed_at_timestamp_ns, 2000);
    EXPECT_TRUE(mgr.active_gaps(scope).empty());
}

TEST(RecoveryMarkerManagerTest, VerifiedRecoveryBySnapshotBoundaryAndTrustedSignal) {
    RecoveryManagerConfig cfg;
    cfg.require_verified_recovery = true;
    RecoveryMarkerManager mgr(cfg);
    const auto scope = make_scope("MSFT");

    mgr.register_gap(scope, make_gap("gap-snap", 50, 60));

    // Snapshot boundary below observed_sequence (55 < 60) must NOT verify the gap.
    RecoveryMarker bad_snap;
    bad_snap.type = RecoveryMarkerType::SnapshotBoundary;
    bad_snap.sequence_number = 55;
    RecoveryVerificationContext bad_ctx;
    bad_ctx.snapshot_boundary_verified = true;
    const auto bad_res = mgr.record_marker(scope, bad_snap, bad_ctx);
    EXPECT_FALSE(bad_res.verified);
    EXPECT_EQ(bad_res.scope_status, RecoveryStatus::Failed);
    EXPECT_EQ(mgr.get_gap("gap-snap")->status, GapStatus::Open);

    // Snapshot boundary >= observed_sequence (60 >= 60) verifies the gap.
    RecoveryMarker good_snap;
    good_snap.type = RecoveryMarkerType::SnapshotBoundary;
    good_snap.sequence_number = 60;
    good_snap.timestamp_ns = 5000;
    RecoveryVerificationContext good_ctx;
    good_ctx.snapshot_boundary_verified = true;
    const auto good_res = mgr.record_marker(scope, good_snap, good_ctx);
    EXPECT_TRUE(good_res.verified);
    EXPECT_EQ(good_res.verification_method, RecoveryVerificationMethod::SnapshotBoundaryVerified);
    EXPECT_EQ(mgr.get_gap("gap-snap")->status, GapStatus::Recovered);

    // Trusted provider signal recovers a new gap.
    mgr.register_gap(scope, make_gap("gap-trusted", 70, 80));
    RecoveryMarker trusted_marker;
    trusted_marker.type = RecoveryMarkerType::ResyncComplete;
    trusted_marker.timestamp_ns = 6000;
    RecoveryVerificationContext trusted_ctx;
    trusted_ctx.trusted_provider_signal = true;
    const auto trusted_res = mgr.record_marker(scope, trusted_marker, trusted_ctx);
    EXPECT_TRUE(trusted_res.verified);
    EXPECT_EQ(trusted_res.verification_method, RecoveryVerificationMethod::TrustedProviderSignal);
    EXPECT_EQ(mgr.get_gap("gap-trusted")->status, GapStatus::Recovered);
}

TEST(RecoveryMarkerManagerTest, UnverifiedRecoveryRejectedWhenRequiredAndAllowedWhenBypassed) {
    // Strict mode: unverified ResyncComplete must NOT mark gap Recovered.
    {
        RecoveryManagerConfig cfg;
        cfg.require_verified_recovery = true;
        RecoveryMarkerManager mgr(cfg);
        const auto scope = make_scope();
        mgr.register_gap(scope, make_gap("gap-strict", 10, 15));

        RecoveryMarker marker;
        marker.type = RecoveryMarkerType::ResyncComplete;
        const auto res = mgr.record_marker(scope, marker);
        EXPECT_FALSE(res.verified);
        EXPECT_EQ(res.scope_status, RecoveryStatus::Failed);
        EXPECT_EQ(mgr.get_gap("gap-strict")->status, GapStatus::Open);
        EXPECT_EQ(mgr.total_unverified_recoveries(), 1u);
    }

    // Relaxed mode: policy bypass allows recovery without evidence.
    {
        RecoveryManagerConfig cfg;
        cfg.require_verified_recovery = false;
        RecoveryMarkerManager mgr(cfg);
        const auto scope = make_scope();
        mgr.register_gap(scope, make_gap("gap-relaxed", 10, 15));

        RecoveryMarker marker;
        marker.type = RecoveryMarkerType::ResyncComplete;
        const auto res = mgr.record_marker(scope, marker);
        EXPECT_FALSE(res.verified);
        EXPECT_EQ(res.verification_method, RecoveryVerificationMethod::UnverifiedPolicyBypass);
        EXPECT_EQ(res.scope_status, RecoveryStatus::Succeeded);
        EXPECT_EQ(mgr.get_gap("gap-relaxed")->status, GapStatus::Recovered);
    }
}

TEST(RecoveryMarkerManagerTest, ExplicitLifecycleTransitionsAndBoundedAuditHistory) {
    RecoveryManagerConfig cfg;
    cfg.max_audit_history = 3;
    RecoveryMarkerManager mgr(cfg);
    const auto scope = make_scope();

    EXPECT_EQ(mgr.scope_status(scope), RecoveryStatus::NotStarted);

    RecoveryMarker start;
    start.type = RecoveryMarkerType::ReplayStart;
    mgr.record_marker(scope, start);
    EXPECT_EQ(mgr.scope_status(scope), RecoveryStatus::InProgress);

    mgr.mark_timed_out(scope, 1000, "replay timeout");
    EXPECT_EQ(mgr.scope_status(scope), RecoveryStatus::TimedOut);

    mgr.mark_aborted(scope, 2000, "operator abort");
    EXPECT_EQ(mgr.scope_status(scope), RecoveryStatus::Aborted);

    mgr.mark_failed(scope, 3000, "downstream failure");
    EXPECT_EQ(mgr.scope_status(scope), RecoveryStatus::Failed);

    // Bounded to last 3 entries.
    EXPECT_EQ(mgr.audit_history().size(), 3u);
    EXPECT_EQ(mgr.audit_history().front().resulting_scope_status, RecoveryStatus::TimedOut);
    EXPECT_EQ(mgr.audit_history().back().resulting_scope_status, RecoveryStatus::Failed);
}

TEST(IncompleteIntervalTrackerTest, SeparateTimestampDomainsNeverMixOrFabricate) {
    IncompleteIntervalTracker tracker;
    const auto scope = make_scope();

    // Open with exchange and ingestion timestamps, but NO receive timestamp.
    TimestampDomainSnapshot open_ts;
    open_ts.exchange_timestamp_ns = 1000;
    open_ts.receive_timestamp_ns = std::nullopt;
    open_ts.ingestion_timestamp_ns = 5000;

    const auto opened = tracker.open_interval(scope, 10, 14, "gap-1", open_ts, "initial gap");
    EXPECT_EQ(opened.interval.missing_count, 5u);
    EXPECT_EQ(opened.interval.status, IntervalStatus::Open);
    EXPECT_EQ(opened.timestamps.exchange_start_ns, 1000);
    EXPECT_FALSE(opened.timestamps.receive_start_ns.has_value());
    EXPECT_EQ(opened.timestamps.ingestion_start_ns, 5000);
    EXPECT_FALSE(opened.timestamps.exchange_duration_ns().has_value());
    EXPECT_FALSE(opened.timestamps.receive_duration_ns().has_value());
    EXPECT_FALSE(opened.timestamps.ingestion_duration_ns().has_value());

    // Close with exchange and receive timestamps, but NO ingestion timestamp.
    TimestampDomainSnapshot close_ts;
    close_ts.exchange_timestamp_ns = 1250;
    close_ts.receive_timestamp_ns = 3000;
    close_ts.ingestion_timestamp_ns = std::nullopt;

    const auto closed = tracker.close_as_recovered(opened.interval.interval_id, close_ts);
    ASSERT_TRUE(closed.has_value());
    EXPECT_EQ(closed->interval.status, IntervalStatus::Recovered);
    EXPECT_EQ(closed->interval.recovered_count, 5u);

    // Exchange has both start (1000) and end (1250) -> duration 250.
    EXPECT_EQ(closed->timestamps.exchange_duration_ns(), 250);
    // Receive has only end (3000), no start -> must be nullopt (never mix domains!).
    EXPECT_FALSE(closed->timestamps.receive_duration_ns().has_value());
    // Ingestion has only start (5000), no end -> must be nullopt (never fabricate!).
    EXPECT_FALSE(closed->timestamps.ingestion_duration_ns().has_value());
}

TEST(IncompleteIntervalTrackerTest, MergesAdjacentAndOverlappingIntervals) {
    IncompleteIntervalTracker tracker;
    const auto scope = make_scope();

    TimestampDomainSnapshot ts1{1000, 2000, 3000};
    const auto i1 = tracker.open_interval(scope, 10, 15, "gap-a", ts1);
    EXPECT_EQ(tracker.open_count(), 1u);

    // Adjacent interval [16, 20] should merge with [10, 15] -> [10, 20].
    TimestampDomainSnapshot ts2{900, std::nullopt, 3500};
    const auto merged = tracker.open_interval(scope, 16, 20, "gap-b", ts2);
    EXPECT_EQ(merged.interval.interval_id, i1.interval.interval_id);
    EXPECT_EQ(merged.interval.start_sequence, 10u);
    EXPECT_EQ(merged.interval.end_sequence, 20u);
    EXPECT_EQ(merged.interval.missing_count, 11u);
    EXPECT_EQ(tracker.open_count(), 1u);
    EXPECT_EQ(tracker.merged_count(), 1u);

    // Earliest start per domain preserved independently.
    EXPECT_EQ(merged.timestamps.exchange_start_ns, 900);
    EXPECT_EQ(merged.timestamps.receive_start_ns, 2000);
    EXPECT_EQ(merged.timestamps.ingestion_start_ns, 3000);
}

TEST(IncompleteIntervalTrackerTest, PartialRecoveryBoundedOpenIntervalsAndEndOfRunClosure) {
    IncompleteIntervalTrackerConfig cfg;
    cfg.max_open_intervals_per_scope = 2;
    cfg.merge_adjacent_or_overlapping = false;
    IncompleteIntervalTracker tracker(cfg);
    const auto scope = make_scope();

    const auto i1 = tracker.open_interval(scope, 10, 14, "g1", TimestampDomainSnapshot{100, 200, 300});
    const auto i2 = tracker.open_interval(scope, 30, 34, "g2", TimestampDomainSnapshot{400, 500, 600});
    EXPECT_EQ(tracker.open_count(), 2u);

    // Partial recovery on i2.
    const auto p2 = tracker.record_partial_recovery(i2.interval.interval_id, 2);
    ASSERT_TRUE(p2.has_value());
    EXPECT_EQ(p2->interval.status, IntervalStatus::PartiallyRecovered);
    EXPECT_EQ(p2->interval.recovered_count, 2u);

    // Opening a 3rd interval evicts oldest (i1) to Unresolved.
    const auto i3 = tracker.open_interval(scope, 50, 54, "g3", TimestampDomainSnapshot{700, 800, 900});
    EXPECT_EQ(tracker.open_count(), 2u);
    EXPECT_EQ(tracker.evicted_count(), 1u);
    EXPECT_EQ(tracker.get_interval(i1.interval.interval_id)->interval.status, IntervalStatus::Unresolved);

    // End-of-run closes remaining open/partially-recovered intervals as ClosedWithoutRecovery.
    TimestampDomainSnapshot eor_ts;
    eor_ts.ingestion_timestamp_ns = 1500;
    const std::size_t closed_count = tracker.close_all_open_without_recovery(eor_ts);
    EXPECT_EQ(closed_count, 2u);
    EXPECT_EQ(tracker.open_count(), 0u);

    const auto final_i2 = tracker.get_interval(i2.interval.interval_id);
    const auto final_i3 = tracker.get_interval(i3.interval.interval_id);
    ASSERT_TRUE(final_i2.has_value());
    ASSERT_TRUE(final_i3.has_value());
    EXPECT_EQ(final_i2->interval.status, IntervalStatus::ClosedWithoutRecovery);
    EXPECT_EQ(final_i3->interval.status, IntervalStatus::ClosedWithoutRecovery);
    // Only ingestion end timestamp was provided; exchange and receive durations must remain nullopt.
    EXPECT_EQ(final_i2->timestamps.ingestion_duration_ns(), 900);
    EXPECT_FALSE(final_i2->timestamps.exchange_duration_ns().has_value());
    EXPECT_FALSE(final_i2->timestamps.receive_duration_ns().has_value());
}

} // namespace
} // namespace lob::ingestion::sequence_integrity
