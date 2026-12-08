#include <gtest/gtest.h>

#include <limits>

#include "ingestion/timestamps/config/timestamp_config.hpp"
#include "ingestion/timestamps/conversion/timestamp_unit_converter.hpp"
#include "ingestion/timestamps/conversion/timezone_converter.hpp"
#include "ingestion/timestamps/engine/timestamp_normalization_engine.hpp"
#include "ingestion/timestamps/metrics/timestamp_metrics.hpp"

namespace {

using namespace lob::ingestion::sources;
using namespace lob::ingestion::timestamps;

TEST(TimestampNormalizationTest, UnitConversionExactAndDetectsOverflow) {
    auto s = TimestampUnitConverter::to_nanoseconds(1700000000LL, TimestampUnit::Seconds);
    EXPECT_TRUE(s.ok);
    EXPECT_EQ(s.epoch_nanoseconds, 1700000000000000000LL);

    auto ms = TimestampUnitConverter::to_nanoseconds(1700000000123LL, TimestampUnit::Milliseconds);
    EXPECT_TRUE(ms.ok);
    EXPECT_EQ(ms.epoch_nanoseconds, 1700000000123000000LL);

    auto us = TimestampUnitConverter::to_nanoseconds(1700000000123456LL, TimestampUnit::Microseconds);
    EXPECT_TRUE(us.ok);
    EXPECT_EQ(us.epoch_nanoseconds, 1700000000123456000LL);

    auto ovf = TimestampUnitConverter::to_nanoseconds(std::numeric_limits<std::int64_t>::max(), TimestampUnit::Seconds);
    EXPECT_FALSE(ovf.ok);
    EXPECT_EQ(ovf.error, UnitConversionError::Overflow);

    auto neg = TimestampUnitConverter::to_nanoseconds(-10, TimestampUnit::Seconds, false);
    EXPECT_FALSE(neg.ok);
    EXPECT_EQ(neg.error, UnitConversionError::NegativeEpochDisallowed);
}

TEST(TimestampNormalizationTest, TimezoneConverterHandlesOffsetsIanaAndDstEdgeCases) {
    TimezoneConverter conv;

    auto z = conv.parse_iso8601_to_utc("2026-11-30T10:00:00.500Z", "UTC", AmbiguousTimezonePolicy::Reject);
    ASSERT_TRUE(z.ok);
    EXPECT_TRUE(z.had_explicit_offset);

    auto ist = conv.parse_iso8601_to_utc("2026-11-30T15:30:00", "Asia/Kolkata", AmbiguousTimezonePolicy::Reject);
    ASSERT_TRUE(ist.ok);
    EXPECT_EQ(ist.resolved_timezone, "Asia/Kolkata");

    // Verify 15:30 IST == 10:00 UTC
    auto utc_ref = conv.parse_iso8601_to_utc("2026-11-30T10:00:00Z", "UTC", AmbiguousTimezonePolicy::Reject);
    ASSERT_TRUE(utc_ref.ok);
    EXPECT_EQ(ist.utc_epoch_ns, utc_ref.utc_epoch_ns);

    // DST fall-back ambiguous time in America/New_York: 2026-11-01 01:30:00
    auto ambig_rej = conv.parse_iso8601_to_utc("2026-11-01T01:30:00", "America/New_York", AmbiguousTimezonePolicy::Reject);
    EXPECT_FALSE(ambig_rej.ok);
    EXPECT_EQ(ambig_rej.error, TimezoneError::AmbiguousLocalTime);

    auto ambig_early = conv.parse_iso8601_to_utc("2026-11-01T01:30:00", "America/New_York", AmbiguousTimezonePolicy::PreferEarliest);
    EXPECT_TRUE(ambig_early.ok);
    EXPECT_TRUE(ambig_early.was_ambiguous);

    // DST spring-forward nonexistent time in America/New_York: 2026-03-08 02:30:00
    auto nonexist = conv.parse_iso8601_to_utc("2026-03-08T02:30:00", "America/New_York", AmbiguousTimezonePolicy::Reject);
    EXPECT_FALSE(nonexist.ok);
    EXPECT_EQ(nonexist.error, TimezoneError::NonexistentLocalTime);

    auto bad_tz = conv.parse_iso8601_to_utc("2026-11-30T10:00:00", "Invalid/Zone", AmbiguousTimezonePolicy::Reject);
    EXPECT_FALSE(bad_tz.ok);
    EXPECT_EQ(bad_tz.error, TimezoneError::InvalidTimezone);
}

TEST(TimestampNormalizationTest, PreservesOriginalAndDetectsNegativeDelayAndRegression) {
    TimestampNormalizationConfig cfg;
    SourceTimestampConfig sc;
    sc.exchange_timestamp.field = "timestamp";
    sc.exchange_timestamp.unit = TimestampUnit::Milliseconds;
    sc.receive_timestamp.enabled = true;
    sc.receive_timestamp.unit = TimestampUnit::Nanoseconds;
    sc.receive_timestamp.semantics = ReceiveTimeSemantics::ProviderGatewayReceive;
    cfg.sources["prov_a"] = sc;

    TimestampRegressionTracker tracker;
    TimestampNormalizationEngine engine;
    TimestampContext ctx{cfg, "run_ts_1", "M01.03", &tracker};

    RawMarketRecord r1;
    r1.source_id = "prov_a";
    r1.source_timestamp = 1700000000000LL; // ms
    r1.source_timestamp_precision = TimestampPrecision::Milliseconds;
    r1.receive_timestamp = 1700000000005000000LL; // +5 ms delivery delay

    auto res1 = engine.normalize(r1, ctx, 0);
    EXPECT_TRUE(res1.diagnostics.valid);
    ASSERT_TRUE(res1.exchange_timestamp.epoch_nanoseconds.has_value());
    EXPECT_EQ(*res1.exchange_timestamp.epoch_nanoseconds, 1700000000000000000LL);
    EXPECT_EQ(res1.original_exchange.provenance.original_unit, TimestampUnit::Milliseconds);
    EXPECT_EQ(res1.history.stages.size(), 2u);
    ASSERT_TRUE(res1.diagnostics.observed_delivery_delay_ns.has_value());
    EXPECT_EQ(*res1.diagnostics.observed_delivery_delay_ns, 5000000LL);

    // Record 2: exchange timestamp moves backwards AND receive < exchange -> warnings
    RawMarketRecord r2;
    r2.source_id = "prov_a";
    r2.source_timestamp = 1699999999000LL;
    r2.source_timestamp_precision = TimestampPrecision::Milliseconds;
    r2.receive_timestamp = 1699999998000000000LL;

    auto res2 = engine.normalize(r2, ctx, 1);
    EXPECT_EQ(res2.diagnostics.max_severity, AnomalySeverity::Warning);
    EXPECT_GE(res2.diagnostics.anomalies.size(), 2u);

    TimestampMetrics metrics;
    metrics.record(res1, 2.0);
    metrics.record(res2, 3.0);
    EXPECT_EQ(metrics.total_processed(), 2u);
    EXPECT_EQ(metrics.negative_delivery_delays(), 1u);
    EXPECT_EQ(metrics.regression_count(), 2u);
}

} // namespace
