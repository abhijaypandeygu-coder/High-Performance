#include <gtest/gtest.h>

#include <filesystem>

#include "ingestion/data_quality/data_quality_coordinator.hpp"
#include "ingestion/event_normalization/event_normalization_coordinator.hpp"
#include "ingestion/sequence_integrity/sequence_integrity_coordinator.hpp"
#include "ingestion/sources/synthetic/synthetic_source.hpp"
#include "ingestion/timestamps/engine/timestamp_normalization_engine.hpp"
#include "ingestion/validation/engine/schema_validation_engine.hpp"

namespace {

using namespace lob::ingestion::sources;
using namespace lob::ingestion::validation;
using namespace lob::ingestion::timestamps;
using namespace lob::ingestion::sequence_integrity;
using namespace lob::ingestion::event_normalization;
using namespace lob::ingestion::data_quality;
namespace fs = std::filesystem;

TEST(DataQualityIntegrationTest, FullM0101ThroughM0106Pipeline) {
    const fs::path out_dir = fs::temp_directory_path() / "lob_m0106_full_pipeline";
    fs::remove_all(out_dir);

    SourceConfig scfg;
    scfg.source_id = "synth_dq";
    scfg.type = SourceType::Synthetic;
    scfg.synthetic.seed = 42;
    scfg.synthetic.event_count = 100;
    scfg.synthetic.instrument = "RELIANCE";
    scfg.synthetic.tick_size = 0.05;
    scfg.synthetic.lot_size = 1;

    SyntheticSource syn;
    ASSERT_TRUE(syn.initialize(scfg).ok());
    auto raw_batch = syn.read_batch(100);
    ASSERT_TRUE(raw_batch.ok());

    ValidationConfig vcfg;
    SchemaRegistry sreg;
    InstrumentRule rel_rule;
    rel_rule.instrument_id = "RELIANCE";
    rel_rule.tick_size_str = "0.05";
    rel_rule.lot_size_str = "1";
    sreg.register_instrument_rule(rel_rule);
    SchemaValidationEngine val_engine;
    ValidationContext vctx{vcfg, sreg, "dq_run_1"};

    TimestampNormalizationConfig tcfg;
    TimestampNormalizationEngine ts_engine;
    TimestampContext tctx{tcfg, "dq_run_1", "M01.03", nullptr};

    SequenceIntegrityCoordinator seq_coord;

    MappingProfileRegistry prof_reg;
    MappingProfile prof;
    prof.profile_id = "synth_profile";
    prof.source_id = "synth_dq";
    prof.event_actions = {
        {"ADD", CanonicalEventType::AddOrder},
        {"CANCEL", CanonicalEventType::CancelOrder},
        {"MODIFY", CanonicalEventType::ModifyOrder},
        {"TRADE", CanonicalEventType::Trade},
        {"SNAPSHOT", CanonicalEventType::DepthSnapshot},
        {"DEPTH_UPDATE", CanonicalEventType::DepthSnapshot}
    };
    prof.side_mapping = {
        {"BUY", lob::ingestion::event_normalization::CanonicalSide::Buy},
        {"SELL", lob::ingestion::event_normalization::CanonicalSide::Sell}
    };
    prof.aggressor_side_mapping = {
        {"BUY", AggressorSide::BuyerInitiated},
        {"SELL", AggressorSide::SellerInitiated}
    };
    ASSERT_TRUE(prof_reg.register_profile(prof).ok());

    InstrumentIdResolver inst_res;
    InstrumentReference ref;
    ref.instrument_id = "RELIANCE";
    ref.symbol = "RELIANCE";
    ref.venue_id = "NSE";
    ref.tick_size_str = "0.05";
    ref.tick_size = DecimalValue::parse("0.05").first.value();
    ref.lot_size_str = "1";
    ref.lot_size = DecimalValue::parse("1").first.value();
    inst_res.register_instrument(ref);
    EventNormalizationCoordinator norm_coord(prof_reg, inst_res);

    DataQualityCoordinator dq;
    dq.begin_run("dq_run_1", {"synth_dq"}, {"RELIANCE"}, {{"seed", 42}}, "1.0", FeedDepthCapability::L3);

    for (std::size_t i = 0; i < raw_batch.value().records.size(); ++i) {
        const auto& raw = raw_batch.value().records[i];
        const auto vrep = val_engine.validate(raw, vctx, i);
        dq.observe_validation(vrep);
        if (!vrep.is_valid()) continue;

        const auto ts = ts_engine.normalize(raw, tctx, i);
        dq.observe_timestamp(ts);

        const auto seq = seq_coord.process_record(raw, ts);
        dq.observe_sequence(raw.source_id, vrep.record_id, seq);

        const auto norm = norm_coord.normalize_record(raw, vrep, ts, seq);
        dq.observe_normalization(norm, ts);
    }

    const auto seq_bundle = seq_coord.build_report_bundle();
    const auto manifest = dq.finalize_run("ds_dq_1", "synthetic_reliance", out_dir.string(), seq_bundle);

    EXPECT_EQ(manifest.record_counts.total_received, 100u);
    EXPECT_EQ(manifest.record_counts.total_accepted + manifest.record_counts.total_rejected, 100u);
    EXPECT_GT(manifest.record_counts.total_accepted, 90u);
    EXPECT_NE(manifest.quality_assessment.classification, DatasetQualityClassification::Unknown);
    EXPECT_EQ(manifest.lineage.size(), 6u);

    const auto rej = dq.rejection_builder().build(manifest.record_counts.total_received);
    ASSERT_TRUE(ReportPersistenceManager::write_all_reports(out_dir.string(), manifest, rej).ok());
    EXPECT_TRUE(fs::exists(out_dir / "dataset_manifest.json"));

    ASSERT_TRUE(syn.close().ok());
    fs::remove_all(out_dir);
}

} // namespace
