#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <fstream>

#include "ingestion/sources/csv/csv_source.hpp"
#include "ingestion/sources/mapping/instrument_mapper.hpp"
#include "ingestion/sources/synthetic/synthetic_source.hpp"
#include "ingestion/validation/engine/schema_validation_engine.hpp"
#include "ingestion/validation/metrics/validation_metrics.hpp"
#include "ingestion/validation/quarantine/quarantine_manager.hpp"

#ifdef LOB_HAS_PARQUET
#include <arrow/api.h>
#include <arrow/io/api.h>
#include <parquet/arrow/writer.h>
#include "ingestion/sources/parquet/parquet_source.hpp"
#endif

namespace {

using namespace lob::ingestion::sources;
using namespace lob::ingestion::validation;
namespace fs = std::filesystem;

TEST(ValidationPipelineIntegrationTest, ValidatesCsvAndSyntheticStreamsSeparatingValidFromQuarantine) {
    const fs::path tmp_dir = fs::temp_directory_path() / "lob_val_pipeline_int";
    fs::remove_all(tmp_dir);
    fs::create_directories(tmp_dir);

    const fs::path csv_path = tmp_dir / "mixed_events.csv";
    {
        std::ofstream ofs(csv_path);
        ofs << "timestamp,symbol,price,quantity,side,event_type,order_id,sequence\n"
            << "1700000000000000000,RELIANCE.NS,2450.50,100,BUY,ADD,O1,1\n"
            << "1700000000001000000,RELIANCE.NS,2450.53,100,BUY,ADD,O2,2\n"   // bad tick
            << "1700000000002000000,RELIANCE.NS,2451.00,-5,SELL,ADD,O3,3\n";   // negative qty
    }

    ValidationConfig vcfg;
    vcfg.quarantine.path = (tmp_dir / "quarantine").string();

    SchemaRegistry sreg;
    InstrumentRule rel;
    rel.instrument_id = "EQ_NSE_RELIANCE";
    rel.tick_size_str = "0.05";
    rel.lot_size_str = "1";
    sreg.register_instrument_rule(rel);

    InstrumentRule rel_synth = rel;
    rel_synth.instrument_id = "RELIANCE";
    sreg.register_instrument_rule(rel_synth);

    InstrumentMapper mapper;
    ASSERT_TRUE(mapper.load_from_json({
        {"version", "1.0"},
        {"mappings", {
            {
                {"internal_instrument_id", "EQ_NSE_RELIANCE"},
                {"internal_symbol", "RELIANCE"},
                {"source_identifier", "csv_01"},
                {"source_symbol", "RELIANCE.NS"}
            }
        }}
    }).ok());

    SchemaValidationEngine engine;
    ValidationContext ctx{vcfg, sreg, "int_run_1"};
    ValidationMetrics metrics;
    QuarantineManager qm(std::make_unique<JsonlQuarantineStorage>(vcfg.quarantine.path, "q.jsonl"), vcfg.quarantine);

    std::vector<RawMarketRecord> valid_downstream;

    // 1. Ingest CSV -> Map -> Validate
    {
        SourceConfig scfg;
        scfg.source_id = "csv_01";
        scfg.type = SourceType::Csv;
        scfg.path = csv_path.string();

        CsvSource csv;
        ASSERT_TRUE(csv.initialize(scfg).ok());
        while (csv.has_more()) {
            auto b = csv.read_batch(100);
            ASSERT_TRUE(b.ok());
            for (auto& rec : b.value().records) {
                auto mres = mapper.resolve(rec.source_id, "", rec.source_instrument_id);
                if (mres.ok()) {
                    rec.internal_instrument_id = mres.value().entry.internal_instrument_id;
                }
            }
            const auto t0 = std::chrono::steady_clock::now();
            auto vbatch = engine.validate_batch(b.value().records, ctx, 0);
            const auto t1 = std::chrono::steady_clock::now();
            const double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
            metrics.record_batch(vbatch, ms);

            for (std::size_t idx : vbatch.valid_indices) {
                valid_downstream.push_back(b.value().records[idx]);
            }
            for (std::size_t idx : vbatch.invalid_indices) {
                ASSERT_TRUE(qm.quarantine(b.value().records[idx], vbatch.reports[idx], "int_run_1").ok());
            }
        }
        ASSERT_TRUE(csv.close().ok());
    }

    // 2. Ingest Synthetic -> Validate
    {
        SourceConfig syn_cfg;
        syn_cfg.source_id = "synth_01";
        syn_cfg.type = SourceType::Synthetic;
        syn_cfg.synthetic.seed = 42;
        syn_cfg.synthetic.event_count = 50;
        syn_cfg.synthetic.instrument = "RELIANCE";
        syn_cfg.synthetic.tick_size = 0.05;
        syn_cfg.synthetic.lot_size = 1;
        syn_cfg.synthetic.initial_price_ticks = 49000;

        SyntheticSource syn;
        ASSERT_TRUE(syn.initialize(syn_cfg).ok());
        auto b = syn.read_batch(50);
        ASSERT_TRUE(b.ok());
        auto vbatch = engine.validate_batch(b.value().records, ctx, 100);
        metrics.record_batch(vbatch, 0.1);
        for (std::size_t idx : vbatch.valid_indices) {
            valid_downstream.push_back(b.value().records[idx]);
        }
        for (std::size_t idx : vbatch.invalid_indices) {
            ASSERT_TRUE(qm.quarantine(b.value().records[idx], vbatch.reports[idx], "int_run_1").ok());
        }
        ASSERT_TRUE(syn.close().ok());
    }

    EXPECT_EQ(valid_downstream.size(), 51u);
    EXPECT_EQ(qm.quarantined_count(), 2u);
    EXPECT_EQ(metrics.total_validated(), 53u);
    EXPECT_EQ(metrics.valid_count(), 51u);
    EXPECT_EQ(metrics.invalid_count(), 2u);

    fs::remove_all(tmp_dir);
}

} // namespace
