#include <gtest/gtest.h>

#include <filesystem>

#include "ingestion/validation/metrics/validation_metrics.hpp"
#include "ingestion/validation/quarantine/quarantine_manager.hpp"

namespace {

using namespace lob::ingestion::sources;
using namespace lob::ingestion::validation;
namespace fs = std::filesystem;

TEST(QuarantineAndMetricsTest, PersistsQuarantinedRecordSanitizesSecretsAndReprocessesSafely) {
    const fs::path qdir = fs::temp_directory_path() / "lob_quarantine_test";
    fs::remove_all(qdir);

    ValidationConfig cfg;
    SchemaRegistry reg;
    InstrumentRule rule;
    rule.instrument_id = "RELIANCE";
    rule.tick_size_str = "0.05";
    rule.lot_size_str = "1";
    reg.register_instrument_rule(rule);

    SchemaValidationEngine engine;
    ValidationContext ctx{cfg, reg, "run_q1"};

    // First pass: missing tick_size for "TCS" -> Invalid -> Quarantine
    RawMarketRecord raw;
    raw.source_id = "csv_01";
    raw.source_instrument_id = "TCS";
    raw.internal_instrument_id = "TCS";
    raw.raw_event_type = "ADD";
    raw.raw_side = "BUY";
    raw.raw_price = "3500.05";
    raw.raw_quantity = "10";
    raw.source_timestamp = 1700000000000000000LL;
    raw.source_timestamp_precision = TimestampPrecision::Nanoseconds;
    raw.source_metadata = "api_key=SECRET12345;file=test.csv";

    auto rep = engine.validate(raw, ctx, 7);
    ASSERT_FALSE(rep.is_valid());

    auto storage = std::make_unique<JsonlQuarantineStorage>(qdir.string(), "q_test.jsonl");
    QuarantineManager qm(std::move(storage), cfg.quarantine);
    auto qres = qm.quarantine(raw, rep, "run_q1");
    ASSERT_TRUE(qres.ok());
    EXPECT_EQ(qres.value().raw_record.source_metadata, "api_key=[REDACTED];file=test.csv");

    // Reprocess after adding TCS rule
    InstrumentRule tcs;
    tcs.instrument_id = "TCS";
    tcs.tick_size_str = "0.05";
    tcs.lot_size_str = "1";
    reg.register_instrument_rule(tcs);

    std::size_t accepted = 0;
    QuarantineFilter filter;
    filter.instrument_id = "TCS";
    auto reproc1 = qm.reprocess(filter, engine, ctx, [&](const QuarantineRecord&, const ValidationReport&) {
        accepted++;
    });
    ASSERT_TRUE(reproc1.ok());
    EXPECT_EQ(reproc1.value().succeeded, 1u);
    EXPECT_EQ(accepted, 1u);

    // Second reprocess must prevent duplicate acceptance
    auto reproc2 = qm.reprocess(filter, engine, ctx, [&](const QuarantineRecord&, const ValidationReport&) {
        accepted++;
    });
    ASSERT_TRUE(reproc2.ok());
    EXPECT_EQ(reproc2.value().skipped_duplicates, 1u);
    EXPECT_EQ(accepted, 1u);

    ValidationMetrics metrics;
    metrics.record_validation(rep, 12.5);
    metrics.set_quarantine_stats(qm.quarantined_count(), qm.write_failure_count(),
                                 qm.reprocess_success_count(), qm.reprocess_failure_count());
    EXPECT_EQ(metrics.invalid_count(), 1u);
    EXPECT_EQ(metrics.quarantined_count(), 1u);
    EXPECT_EQ(metrics.reprocessing_success_count(), 1u);
    EXPECT_DOUBLE_EQ(metrics.percentile_latency_us(0.5), 12.5);

    fs::remove_all(qdir);
}

} // namespace
