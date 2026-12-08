#include <gtest/gtest.h>

#include <chrono>

#include "ingestion/sources/synthetic/synthetic_source.hpp"
#include "ingestion/timestamps/engine/timestamp_normalization_engine.hpp"
#include "ingestion/timestamps/metrics/timestamp_metrics.hpp"
#include "ingestion/validation/engine/schema_validation_engine.hpp"

namespace {

using namespace lob::ingestion::sources;
using namespace lob::ingestion::validation;
using namespace lob::ingestion::timestamps;

TEST(TimestampPipelineIntegrationTest, ConnectsM0101SyntheticThroughM0102ValidationToM0103Timestamps) {
    SourceConfig scfg;
    scfg.source_id = "synth_ts";
    scfg.type = SourceType::Synthetic;
    scfg.synthetic.seed = 123;
    scfg.synthetic.event_count = 100;
    scfg.synthetic.instrument = "RELIANCE";
    scfg.synthetic.tick_size = 0.05;
    scfg.synthetic.lot_size = 1;

    SyntheticSource syn;
    ASSERT_TRUE(syn.initialize(scfg).ok());
    auto batch = syn.read_batch(100);
    ASSERT_TRUE(batch.ok());

    ValidationConfig vcfg;
    SchemaRegistry sreg;
    InstrumentRule rel;
    rel.instrument_id = "RELIANCE";
    rel.tick_size_str = "0.05";
    rel.lot_size_str = "1";
    sreg.register_instrument_rule(rel);

    SchemaValidationEngine val_engine;
    ValidationContext vctx{vcfg, sreg, "ts_int_run"};
    auto vbatch = val_engine.validate_batch(batch.value().records, vctx, 0);
    ASSERT_EQ(vbatch.valid_count, 100u);

    std::vector<RawMarketRecord> valid_records;
    valid_records.reserve(vbatch.valid_count);
    for (std::size_t idx : vbatch.valid_indices) {
        valid_records.push_back(batch.value().records[idx]);
    }

    TimestampNormalizationConfig tcfg;
    TimestampRegressionTracker tracker;
    TimestampNormalizationEngine ts_engine;
    TimestampContext tctx{tcfg, "ts_int_run", "M01.03", &tracker};

    const auto t0 = std::chrono::steady_clock::now();
    auto normalized = ts_engine.normalize_batch(valid_records, tctx, 0);
    const auto t1 = std::chrono::steady_clock::now();
    const double per_rec_us = std::chrono::duration<double, std::micro>(t1 - t0).count() / 100.0;

    TimestampMetrics tmetrics;
    for (const auto& item : normalized) {
        tmetrics.record(item, per_rec_us);
        EXPECT_TRUE(item.diagnostics.valid);
        EXPECT_TRUE(item.exchange_timestamp.valid);
        EXPECT_TRUE(item.ingestion_timestamp.valid);
    }

    EXPECT_EQ(tmetrics.total_processed(), 100u);
    EXPECT_EQ(tmetrics.successful_conversions(), 100u);
    EXPECT_EQ(tmetrics.regression_count(), 0u);
    ASSERT_TRUE(syn.close().ok());
}

} // namespace
