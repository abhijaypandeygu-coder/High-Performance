#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <optional>
#include <string>

#include "ingestion/sequence_integrity/continuity_validator.hpp"
#include "ingestion/sequence_integrity/duplicate_detector.hpp"
#include "ingestion/sequence_integrity/event_fingerprint.hpp"
#include "ingestion/sequence_integrity/out_of_order_detector.hpp"
#include "ingestion/sequence_integrity/sequence_gap_detector.hpp"

namespace lob::ingestion::sequence_integrity {
namespace {

SequenceScopeKey make_scope(const std::string& src = "binance",
                            const std::string& inst = "BTCUSDT") {
    SequenceScopeKey key;
    key.source_id = src;
    key.instrument_id = inst;
    return key;
}

sources::RawMarketRecord make_record(std::uint64_t seq,
                                     const std::string& price = "50000.00",
                                     const std::string& qty = "1.25") {
    sources::RawMarketRecord rec;
    rec.source_id = "binance";
    rec.source_instrument_id = "BTCUSDT";
    rec.internal_instrument_id = "BTC-USD";
    rec.raw_event_type = "ADD";
    rec.raw_side = "BUY";
    rec.raw_price = price;
    rec.raw_quantity = qty;
    rec.raw_order_id = "ord-100";
    rec.source_timestamp = 1700000000000000000LL;
    rec.source_sequence = seq;
    return rec;
}

timestamps::NormalizedTimestampSet make_ts(std::int64_t exch_ns,
                                           std::int64_t recv_ns,
                                           std::int64_t ing_ns) {
    timestamps::NormalizedTimestampSet ts;
    ts.exchange_timestamp.epoch_nanoseconds = exch_ns;
    ts.exchange_timestamp.valid = true;
    ts.receive_timestamp.epoch_nanoseconds = recv_ns;
    ts.receive_timestamp.valid = true;
    ts.ingestion_timestamp.epoch_nanoseconds = ing_ns;
    ts.ingestion_timestamp.valid = true;
    return ts;
}

ParsedSequence make_parsed(std::uint64_t value) {
    ParsedSequence p;
    p.value = value;
    p.status = SequenceParseStatus::Parsed;
    p.raw_value = std::to_string(value);
    return p;
}

// ============================================================================
// EventFingerprintGenerator Tests
// ============================================================================

TEST(EventFingerprintTest, DeterministicAndSensitiveToPayload) {
    EventFingerprintGenerator gen;
    const auto rec1 = make_record(1, "50000.00", "1.25");
    const auto rec2 = make_record(2, "50000.00", "1.25"); // sequence ignored by default
    const auto rec3 = make_record(1, "50001.00", "1.25"); // price changed

    EXPECT_EQ(gen.compute(rec1), gen.compute(rec2));
    EXPECT_NE(gen.compute(rec1), gen.compute(rec3));
    EXPECT_EQ(gen.compute_hex(rec1).size(), 16U);
}

TEST(EventFingerprintTest, ConfigurableFields) {
    EventFingerprintConfig cfg;
    cfg.include_source_sequence = true;
    EventFingerprintGenerator gen(cfg);

    const auto rec1 = make_record(1, "50000.00", "1.25");
    const auto rec2 = make_record(2, "50000.00", "1.25");
    EXPECT_NE(gen.compute(rec1), gen.compute(rec2));
}

// ============================================================================
// DuplicateDetector Tests
// ============================================================================

TEST(DuplicateDetectorTest, ClassifiesExactConflictingAndPotentialDuplicates) {
    DuplicateDetector detector(16);
    SequencePolicy policy;
    policy.duplicate_window_size = 16;
    const auto scope = make_scope();

    auto r1 = detector.check_and_record(scope, 10, "fp_a", 0, 1000, policy);
    EXPECT_EQ(r1.classification, DuplicateClassification::None);
    EXPECT_EQ(r1.disposition, SequenceDisposition::Accept);

    auto r2 = detector.check_and_record(scope, 10, "fp_a", 1, 1001, policy);
    EXPECT_EQ(r2.classification, DuplicateClassification::ExactDuplicate);
    EXPECT_EQ(r2.disposition, policy.duplicate_disposition);
    ASSERT_TRUE(r2.anomaly.has_value());
    EXPECT_EQ(r2.anomaly->type, SequenceAnomalyType::ExactDuplicate);

    auto r3 = detector.check_and_record(scope, 10, "fp_b", 2, 1002, policy);
    EXPECT_EQ(r3.classification, DuplicateClassification::ConflictingDuplicate);
    EXPECT_EQ(r3.disposition, policy.conflicting_duplicate_disposition);
    ASSERT_TRUE(r3.anomaly.has_value());
    EXPECT_EQ(r3.anomaly->type, SequenceAnomalyType::ConflictingDuplicate);

    auto r4 = detector.check_and_record(scope, 10, "", 3, 1003, policy);
    EXPECT_EQ(r4.classification, DuplicateClassification::PotentialDuplicate);
    ASSERT_TRUE(r4.anomaly.has_value());
    EXPECT_EQ(r4.anomaly->type, SequenceAnomalyType::PotentialDuplicate);
}

TEST(DuplicateDetectorTest, BoundedHistoryEvictsOldestFIFO) {
    DuplicateDetector detector(3);
    SequencePolicy policy;
    policy.duplicate_window_size = 3;
    const auto scope = make_scope();

    EXPECT_EQ(detector.check_and_record(scope, 1, "fp1", 0, 100, policy).classification,
              DuplicateClassification::None);
    EXPECT_EQ(detector.check_and_record(scope, 2, "fp2", 1, 200, policy).classification,
              DuplicateClassification::None);
    EXPECT_EQ(detector.check_and_record(scope, 3, "fp3", 2, 300, policy).classification,
              DuplicateClassification::None);
    EXPECT_EQ(detector.tracked_entries(scope), 3U);

    // Inserting 4 evicts 1
    EXPECT_EQ(detector.check_and_record(scope, 4, "fp4", 3, 400, policy).classification,
              DuplicateClassification::None);
    EXPECT_EQ(detector.tracked_entries(scope), 3U);
    EXPECT_EQ(detector.eviction_count(), 1U);

    // 1 was evicted, so re-inserting 1 is no longer seen as duplicate
    EXPECT_EQ(detector.check_and_record(scope, 1, "fp1", 4, 500, policy).classification,
              DuplicateClassification::None);
}

// ============================================================================
// SequenceGapDetector Tests
// ============================================================================

TEST(SequenceGapDetectorTest, DetectsAndClassifiesGaps) {
    SequenceGapDetector detector;
    SequencePolicy policy;
    policy.expected_step = 1;
    policy.burst_gap_threshold = 5;
    policy.large_gap_threshold = 100;
    policy.catastrophic_gap_threshold = 10000;
    const auto scope = make_scope();

    auto r0 = detector.evaluate(scope, 10, 0, 1000, policy);
    EXPECT_TRUE(r0.is_initial);
    EXPECT_FALSE(r0.gap_detected);

    // Contiguous
    auto r1 = detector.evaluate(scope, 11, 1, 1001, policy);
    EXPECT_FALSE(r1.gap_detected);

    // Single missing (12 missing, observed 13)
    auto r2 = detector.evaluate(scope, 13, 2, 1002, policy);
    EXPECT_TRUE(r2.gap_detected);
    ASSERT_TRUE(r2.gap.has_value());
    EXPECT_EQ(r2.gap->missing_count, 1U);
    EXPECT_EQ(r2.gap->classification, GapClassification::SingleMissing);
    EXPECT_EQ(r2.gap->severity, GapSeverity::Warning);

    // Large gap (150 missing)
    auto r3 = detector.evaluate(scope, 164, 3, 1003, policy);
    EXPECT_TRUE(r3.gap_detected);
    ASSERT_TRUE(r3.gap.has_value());
    EXPECT_EQ(r3.gap->missing_count, 150U);
    EXPECT_EQ(r3.gap->classification, GapClassification::LargeGap);
    EXPECT_EQ(r3.gap->severity, GapSeverity::Error);

    // Catastrophic gap
    auto r4 = detector.evaluate(scope, 20000, 4, 1004, policy);
    EXPECT_TRUE(r4.gap_detected);
    ASSERT_TRUE(r4.gap.has_value());
    EXPECT_EQ(r4.gap->classification, GapClassification::CatastrophicGap);
    EXPECT_EQ(r4.gap->severity, GapSeverity::Critical);
}

TEST(SequenceGapDetectorTest, SupportsUint32WraparoundAndSessionReset) {
    SequenceGapDetector detector;
    SequencePolicy policy;
    policy.numeric_type = SequenceNumericType::Uint32;
    policy.allow_wraparound = true;
    const auto scope = make_scope();

    const std::uint64_t u32_max = std::numeric_limits<std::uint32_t>::max();
    EXPECT_FALSE(detector.evaluate(scope, u32_max, 0, 1000, policy).gap_detected);

    auto wrap = detector.evaluate(scope, 0, 1, 1001, policy);
    EXPECT_TRUE(wrap.wraparound_detected);
    EXPECT_FALSE(wrap.gap_detected);
    ASSERT_TRUE(wrap.anomaly.has_value());
    EXPECT_EQ(wrap.anomaly->type, SequenceAnomalyType::WrapAround);

    // Session reset
    detector.notify_session_reset(scope, 1);
    auto reset_res = detector.evaluate(scope, 1, 2, 2000, policy);
    EXPECT_TRUE(reset_res.session_reset_applied);
    EXPECT_FALSE(reset_res.gap_detected);
    EXPECT_EQ(detector.expected_next(scope), 2U);
}

// ============================================================================
// OutOfOrderDetector Tests
// ============================================================================

TEST(OutOfOrderDetectorTest, BoundedToleranceAndTimestampRegression) {
    OutOfOrderDetector detector;
    SequencePolicy policy;
    policy.reorder_window_size = 5;
    const auto scope = make_scope();

    auto r0 = detector.evaluate(scope, 100, 0, make_ts(1000, 1010, 1020), policy);
    EXPECT_EQ(r0.classification, OrderingClassification::Initial);

    auto r1 = detector.evaluate(scope, 101, 1, make_ts(2000, 2010, 2020), policy);
    EXPECT_EQ(r1.classification, OrderingClassification::InOrder);

    // Out-of-order within tolerance (lag = 3 <= 5) with exchange timestamp regression
    auto r2 = detector.evaluate(scope, 98, 2, make_ts(1500, 2050, 2060), policy);
    EXPECT_EQ(r2.classification, OrderingClassification::OutOfOrder);
    EXPECT_TRUE(r2.within_reorder_tolerance);
    EXPECT_EQ(r2.sequence_lag, 3U);
    EXPECT_TRUE(r2.timestamp_regression.exchange_timestamp_regressed);
    EXPECT_FALSE(r2.timestamp_regression.receive_timestamp_regressed);

    // Late arrival outside tolerance (lag = 20 > 5)
    auto r3 = detector.evaluate(scope, 81, 3, make_ts(1200, 2100, 2110), policy);
    EXPECT_EQ(r3.classification, OrderingClassification::LateArrival);
    EXPECT_FALSE(r3.within_reorder_tolerance);
    EXPECT_EQ(r3.sequence_lag, 20U);

    // Highest accepted sequence never moves backward
    EXPECT_EQ(detector.highest_accepted_sequence(scope), 101U);
}

// ============================================================================
// ContinuityValidator Tests
// ============================================================================

TEST(ContinuityValidatorTest, FullLifecycleTransitions) {
    ContinuityValidator validator;
    const auto scope = make_scope();

    EXPECT_EQ(validator.state(scope), ContinuityState::Uninitialized);

    // Uninitialized -> Continuous
    auto t1 = validator.on_event(
        scope, make_parsed(1), OrderingClassification::Initial, DuplicateClassification::None, false, 0);
    EXPECT_EQ(t1.new_state, ContinuityState::Continuous);

    // Continuous -> GapDetected
    auto t2 = validator.on_event(
        scope, make_parsed(5), OrderingClassification::GapAdvance, DuplicateClassification::None, true, 1);
    EXPECT_EQ(t2.new_state, ContinuityState::GapDetected);

    // GapDetected -> Recovering
    RecoveryMarker start_marker;
    start_marker.type = RecoveryMarkerType::SnapshotStart;
    start_marker.status = RecoveryStatus::InProgress;
    start_marker.record_index = 2;
    auto t3 = validator.on_recovery_marker(scope, start_marker);
    EXPECT_EQ(t3.new_state, ContinuityState::Recovering);

    // Recovering -> Resynchronized
    RecoveryMarker end_marker;
    end_marker.type = RecoveryMarkerType::SnapshotEnd;
    end_marker.status = RecoveryStatus::Succeeded;
    end_marker.record_index = 3;
    auto t4 = validator.on_recovery_marker(scope, end_marker);
    EXPECT_EQ(t4.new_state, ContinuityState::Resynchronized);

    // Resynchronized -> Continuous
    auto t5 = validator.on_event(
        scope, make_parsed(6), OrderingClassification::InOrder, DuplicateClassification::None, false, 4);
    EXPECT_EQ(t5.new_state, ContinuityState::Continuous);

    // Continuous -> OutOfOrder -> Continuous
    auto t6 = validator.on_event(
        scope, make_parsed(4), OrderingClassification::OutOfOrder, DuplicateClassification::None, false, 5);
    EXPECT_EQ(t6.new_state, ContinuityState::OutOfOrder);

    auto t7 = validator.on_event(
        scope, make_parsed(7), OrderingClassification::InOrder, DuplicateClassification::None, false, 6);
    EXPECT_EQ(t7.new_state, ContinuityState::Continuous);

    // Continuous -> DuplicateDetected -> Continuous
    auto t8 = validator.on_event(
        scope, make_parsed(7), OrderingClassification::Duplicate, DuplicateClassification::ExactDuplicate, false, 7);
    EXPECT_EQ(t8.new_state, ContinuityState::DuplicateDetected);

    auto t9 = validator.on_event(
        scope, make_parsed(8), OrderingClassification::InOrder, DuplicateClassification::None, false, 8);
    EXPECT_EQ(t9.new_state, ContinuityState::Continuous);

    // Continuous -> Invalid
    ParsedSequence bad;
    bad.status = SequenceParseStatus::Malformed;
    auto t10 = validator.on_event(
        scope, bad, OrderingClassification::Invalid, DuplicateClassification::None, false, 9);
    EXPECT_EQ(t10.new_state, ContinuityState::Invalid);

    // Recovery failure -> Unknown
    RecoveryMarker fail_marker;
    fail_marker.type = RecoveryMarkerType::GapFillEnd;
    fail_marker.status = RecoveryStatus::Failed;
    fail_marker.record_index = 10;
    auto t11 = validator.on_recovery_marker(scope, fail_marker);
    EXPECT_EQ(t11.new_state, ContinuityState::Unknown);

    auto sum = validator.summary(scope);
    ASSERT_TRUE(sum.has_value());
    EXPECT_EQ(sum->total_events, 8U);
    EXPECT_EQ(sum->gap_events, 1U);
    EXPECT_EQ(sum->out_of_order_events, 1U);
    EXPECT_EQ(sum->duplicate_events, 1U);
    EXPECT_EQ(sum->invalid_events, 1U);
    EXPECT_EQ(sum->recovery_transitions, 3U);
}

} // namespace
} // namespace lob::ingestion::sequence_integrity
