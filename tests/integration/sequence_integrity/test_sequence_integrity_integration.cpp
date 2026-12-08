#include <gtest/gtest.h>

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include "ingestion/sequence_integrity/sequence_integrity_coordinator.hpp"
#include "ingestion/sequence_integrity/sequence_integrity_reporter.hpp"
#include "ingestion/sources/synthetic/synthetic_source.hpp"
#include "ingestion/timestamps/engine/timestamp_normalization_engine.hpp"
#include "ingestion/validation/engine/schema_validation_engine.hpp"

namespace {

using namespace lob::ingestion::sources;
using namespace lob::ingestion::validation;
using namespace lob::ingestion::timestamps;
using namespace lob::ingestion::sequence_integrity;

TEST(SequenceIntegrityIntegrationTest, EndToEndM0101ToM0104CleanStream) {
    SourceConfig scfg;
    scfg.source_id = "synth_seq";
    scfg.type = SourceType::Synthetic;
    scfg.synthetic.seed = 42;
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
    ValidationContext vctx{vcfg, sreg, "seq_int_run"};
    auto vbatch = val_engine.validate_batch(batch.value().records, vctx, 0);
    ASSERT_EQ(vbatch.valid_count, 100u);

    std::vector<RawMarketRecord> valid_records;
    valid_records.reserve(vbatch.valid_count);
    for (std::size_t idx : vbatch.valid_indices) {
        valid_records.push_back(batch.value().records[idx]);
    }

    TimestampNormalizationConfig tcfg;
    TimestampRegressionTracker ts_tracker;
    TimestampNormalizationEngine ts_engine;
    TimestampContext tctx{tcfg, "seq_int_run", "M01.03", &ts_tracker};
    auto normalized = ts_engine.normalize_batch(valid_records, tctx, 0);
    ASSERT_EQ(normalized.size(), valid_records.size());

    SequenceIntegrityConfig seq_cfg;
    SequenceIntegrityCoordinator coordinator(seq_cfg);

    for (std::size_t i = 0; i < valid_records.size(); ++i) {
        auto res = coordinator.process_record(valid_records[i], normalized[i]);
        EXPECT_TRUE(res.parsed_sequence.valid());
        EXPECT_EQ(res.final_disposition, SequenceDisposition::Accept);
        EXPECT_FALSE(res.gap.gap_detected);
        EXPECT_EQ(res.duplicate.classification, DuplicateClassification::None);
    }

    const auto closed = coordinator.finalize_run();
    EXPECT_EQ(closed, 0u);

    const auto snap = coordinator.metrics().snapshot();
    EXPECT_EQ(snap.total_records, 100u);
    EXPECT_EQ(snap.parsed_ok, 100u);
    EXPECT_EQ(snap.gaps_detected, 0u);
    EXPECT_EQ(snap.exact_duplicates, 0u);
    EXPECT_EQ(snap.out_of_order_events, 0u);
    EXPECT_EQ(snap.disposition_accept, 100u);
    EXPECT_EQ(snap.latency.sample_count, 100u);

    ASSERT_TRUE(syn.close().ok());
}

TEST(SequenceIntegrityIntegrationTest, GapDuplicateRecoveryAndJsonlReport) {
    SequenceIntegrityConfig cfg;
    SequenceIntegrityCoordinator coordinator(cfg);

    auto make_rec = [](std::uint64_t seq, std::int64_t ts_ns, const std::string& order_id) {
        RawMarketRecord rec;
        rec.source_id = "nse_feed";
        rec.source_instrument_id = "INFY";
        rec.internal_instrument_id = "INFY";
        rec.source_sequence = seq;
        rec.raw_event_type = "ADD";
        rec.raw_side = "BUY";
        rec.raw_price = "1500.00";
        rec.raw_quantity = "10";
        rec.raw_order_id = order_id;
        rec.source_timestamp = ts_ns;
        return rec;
    };

    auto make_ts = [](std::int64_t ex_ns, std::int64_t rx_ns, std::int64_t ing_ns) {
        NormalizedTimestampSet ts;
        ts.exchange_timestamp.valid = true;
        ts.exchange_timestamp.epoch_nanoseconds = ex_ns;
        ts.receive_timestamp.valid = true;
        ts.receive_timestamp.epoch_nanoseconds = rx_ns;
        ts.ingestion_timestamp.valid = true;
        ts.ingestion_timestamp.epoch_nanoseconds = ing_ns;
        return ts;
    };

    // seq 1, 2 (in-order)
    auto r1 = coordinator.process_record(make_rec(1, 1000, "O1"), make_ts(1000, 1010, 1020));
    EXPECT_EQ(r1.final_disposition, SequenceDisposition::Accept);
    ASSERT_TRUE(r1.scope.has_value());
    const SequenceScopeKey scope = *r1.scope;

    auto r2 = coordinator.process_record(make_rec(2, 2000, "O2"), make_ts(2000, 2010, 2020));
    EXPECT_EQ(r2.final_disposition, SequenceDisposition::Accept);

    // Exact duplicate of seq 2
    auto r2_dup = coordinator.process_record(make_rec(2, 2000, "O2"), make_ts(2000, 2015, 2025));
    EXPECT_EQ(r2_dup.duplicate.classification, DuplicateClassification::ExactDuplicate);
    EXPECT_EQ(r2_dup.final_disposition, SequenceDisposition::Exclude);

    // Gap: jump to seq 6 (missing 3, 4, 5)
    auto r6 = coordinator.process_record(make_rec(6, 6000, "O6"), make_ts(6000, 6010, 6020));
    EXPECT_TRUE(r6.gap.gap_detected);
    ASSERT_TRUE(r6.gap.gap.has_value());
    EXPECT_EQ(r6.gap.gap->missing_count, 3u);
    EXPECT_TRUE(r6.opened_interval.has_value());
    EXPECT_EQ(r6.final_disposition, SequenceDisposition::AcceptAndFlag);

    // Verified recovery marker for [3, 5]
    RecoveryMarker marker;
    marker.type = RecoveryMarkerType::GapFillEnd;
    marker.start_sequence = 3;
    marker.end_sequence = 5;
    marker.timestamp_ns = 7000;
    marker.reason = "replayed missing 3..5";

    RecoveryVerificationContext vctx;
    vctx.missing_sequences_reconciled = true;
    vctx.reconciled_start_sequence = 3;
    vctx.reconciled_end_sequence = 5;

    TimestampDomainSnapshot close_ts{7000, 7010, 7020};
    auto eval = coordinator.process_recovery_marker(scope, marker, vctx, close_ts);
    EXPECT_TRUE(eval.verified);
    EXPECT_EQ(eval.recovered_gap_ids.size(), 1u);

    // Next in-order event seq 7
    auto r7 = coordinator.process_record(make_rec(7, 8000, "O7"), make_ts(8000, 8010, 8020));
    EXPECT_EQ(r7.final_disposition, SequenceDisposition::Accept);

    const auto snap = coordinator.metrics().snapshot();
    EXPECT_EQ(snap.total_records, 5u);
    EXPECT_EQ(snap.exact_duplicates, 1u);
    EXPECT_EQ(snap.gaps_detected, 1u);
    EXPECT_EQ(snap.verified_recoveries, 1u);
    EXPECT_EQ(snap.intervals_opened, 1u);
    EXPECT_EQ(snap.intervals_recovered, 1u);

    // Export JSONL report
    const auto tmp_path = (std::filesystem::temp_directory_path() / "seq_integrity_int_report.jsonl").string();
    SequenceIntegrityReporter reporter;
    auto export_res = reporter.export_jsonl(tmp_path, coordinator.build_report_bundle());
    ASSERT_TRUE(export_res.ok());
    EXPECT_GT(export_res.value(), 3u);

    std::ifstream in(tmp_path);
    ASSERT_TRUE(in.is_open());
    std::string first_line;
    ASSERT_TRUE(std::getline(in, first_line));
    auto parsed = nlohmann::json::parse(first_line);
    EXPECT_EQ(parsed["record_type"], "metrics_summary");
    in.close();
    std::remove(tmp_path.c_str());

    // Parquet export
#if defined(LOB_HAS_PARQUET) && LOB_HAS_PARQUET
    const auto pq_path = (std::filesystem::temp_directory_path() / "seq_integrity_int_report.parquet").string();
    auto pq_res = reporter.export_parquet(pq_path, coordinator.build_report_bundle());
    ASSERT_TRUE(pq_res.ok());
    EXPECT_GT(pq_res.value(), 0u);
    std::remove(pq_path.c_str());
#else
    auto pq_res = reporter.export_parquet("unused.parquet", coordinator.build_report_bundle());
    EXPECT_FALSE(pq_res.ok());
    EXPECT_EQ(pq_res.error().code, "SEQ_PARQUET_DISABLED");
#endif
}

} // namespace
