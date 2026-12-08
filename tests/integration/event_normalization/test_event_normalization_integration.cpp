#include <gtest/gtest.h>

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include "ingestion/event_normalization/event_normalization_coordinator.hpp"
#include "ingestion/event_normalization/event_normalization_reporter.hpp"
#include "ingestion/sequence_integrity/sequence_integrity_coordinator.hpp"
#include "ingestion/sources/csv/csv_source.hpp"
#include "ingestion/sources/synthetic/synthetic_source.hpp"
#include "ingestion/timestamps/engine/timestamp_normalization_engine.hpp"
#include "ingestion/validation/engine/schema_validation_engine.hpp"

#if defined(LOB_HAS_PARQUET) && LOB_HAS_PARQUET
#include <arrow/api.h>
#include <arrow/io/api.h>
#include <parquet/arrow/reader.h>
#endif

namespace {

using namespace lob::ingestion::sources;
using namespace lob::ingestion::validation;
using namespace lob::ingestion::timestamps;
using namespace lob::ingestion::sequence_integrity;
using namespace lob::ingestion::event_normalization;
using NormSide = lob::ingestion::event_normalization::CanonicalSide;

MappingProfileRegistry make_test_profile_registry() {
    MappingProfileRegistry reg;
    MappingProfile p;
    p.profile_id = "integration_default_l3";
    p.version = "1.0.0";
    p.source_id = "";
    p.case_insensitive_matching = true;
    p.allow_aggregate_add_orders = false;
    p.is_l3_feed = false;
    p.event_actions = {
        {"ADD", CanonicalEventType::AddOrder},
        {"NEW", CanonicalEventType::AddOrder},
        {"CANCEL", CanonicalEventType::CancelOrder},
        {"DELETE", CanonicalEventType::CancelOrder},
        {"MODIFY", CanonicalEventType::ModifyOrder},
        {"REPLACE", CanonicalEventType::ModifyOrder},
        {"TRADE", CanonicalEventType::Trade},
        {"SNAPSHOT", CanonicalEventType::DepthSnapshot},
        {"DEPTH_SNAPSHOT", CanonicalEventType::DepthSnapshot},
        {"DEPTH_UPDATE", CanonicalEventType::DepthSnapshot}
    };
    p.side_mapping = {
        {"BUY", NormSide::Buy},
        {"B", NormSide::Buy},
        {"BID", NormSide::Buy},
        {"SELL", NormSide::Sell},
        {"S", NormSide::Sell},
        {"ASK", NormSide::Sell}
    };
    p.book_side_mapping = {
        {"BID", NormSide::Buy},
        {"BUY", NormSide::Buy},
        {"ASK", NormSide::Sell},
        {"SELL", NormSide::Sell}
    };
    p.aggressor_side_mapping = {
        {"BUY", AggressorSide::BuyerInitiated},
        {"B", AggressorSide::BuyerInitiated},
        {"BUYER_INITIATED", AggressorSide::BuyerInitiated},
        {"SELL", AggressorSide::SellerInitiated},
        {"S", AggressorSide::SellerInitiated},
        {"SELLER_INITIATED", AggressorSide::SellerInitiated},
        {"UNKNOWN", AggressorSide::Unknown}
    };
    p.trade_condition_mapping = {
        {"REGULAR", TradeCondition::Regular},
        {"AUCTION", TradeCondition::Auction},
        {"CORRECTION", TradeCondition::Correction},
        {"CANCELLATION", TradeCondition::Cancellation}
    };
    p.cancellation_semantics_mapping = {
        {"FULL", CancellationSemantics::Full},
        {"PARTIAL", CancellationSemantics::Partial},
        {"LEVEL_REDUCTION", CancellationSemantics::LevelReduction}
    };
    p.modification_semantics_mapping = {
        {"IN_PLACE", ModificationSemantics::InPlace},
        {"CANCEL_REPLACE", ModificationSemantics::CancelReplace}
    };
    p.price_config.representation = PriceRepresentation::DecimalString;
    p.price_config.policy = ConversionPolicy::StrictGrid;
    p.quantity_config.representation = QuantityRepresentation::Integer;
    p.quantity_config.policy = ConversionPolicy::StrictGrid;

    auto res = reg.register_profile(p);
    EXPECT_TRUE(res.ok()) << res.error().message;
    return reg;
}

InstrumentIdResolver make_test_instrument_resolver() {
    InstrumentIdResolver resolver;

    InstrumentReference rel;
    rel.instrument_id = "EQ_NSE_RELIANCE";
    rel.venue_id = "NSE";
    rel.symbol = "RELIANCE";
    rel.asset_class = "EQUITY";
    rel.instrument_type = "SPOT";
    rel.currency = "INR";
    rel.tick_size_str = "0.05";
    rel.tick_size = DecimalValue::parse("0.05").first.value();
    rel.quantity_unit = "shares";
    rel.quantity_scale = 0;
    rel.lot_size_str = "1";
    rel.lot_size = DecimalValue::parse("1").first.value();
    rel.minimum_quantity_increment = 1;
    rel.contract_multiplier_str = "1";
    rel.contract_multiplier = DecimalValue::parse("1").first.value();
    rel.metadata_version = "2025.01.01";
    EXPECT_TRUE(resolver.register_instrument(rel).ok());

    InstrumentAlias rel_alias;
    rel_alias.alias_symbol = "RELIANCE";
    rel_alias.instrument_id = "EQ_NSE_RELIANCE";
    EXPECT_TRUE(resolver.register_alias(rel_alias).ok());

    InstrumentReference aapl;
    aapl.instrument_id = "EQ_NASDAQ_AAPL";
    aapl.venue_id = "NASDAQ";
    aapl.symbol = "AAPL";
    aapl.asset_class = "EQUITY";
    aapl.instrument_type = "SPOT";
    aapl.currency = "USD";
    aapl.tick_size_str = "0.01";
    aapl.tick_size = DecimalValue::parse("0.01").first.value();
    aapl.quantity_unit = "shares";
    aapl.quantity_scale = 0;
    aapl.lot_size_str = "1";
    aapl.lot_size = DecimalValue::parse("1").first.value();
    aapl.minimum_quantity_increment = 1;
    aapl.contract_multiplier_str = "1";
    aapl.contract_multiplier = DecimalValue::parse("1").first.value();
    aapl.metadata_version = "2025.01.01";
    EXPECT_TRUE(resolver.register_instrument(aapl).ok());

    InstrumentAlias aapl_alias;
    aapl_alias.alias_symbol = "AAPL";
    aapl_alias.instrument_id = "EQ_NASDAQ_AAPL";
    EXPECT_TRUE(resolver.register_alias(aapl_alias).ok());

    return resolver;
}

TEST(EventNormalizationIntegrationTest, FullPipelineSyntheticM0101ToM0105) {
    // M01.01 SyntheticSource
    SourceConfig scfg;
    scfg.source_id = "synthetic_test_01";
    scfg.type = SourceType::Synthetic;
    scfg.synthetic.seed = 2025;
    scfg.synthetic.event_count = 100;
    scfg.synthetic.instrument = "RELIANCE";
    scfg.synthetic.tick_size = 0.05;
    scfg.synthetic.lot_size = 1;

    SyntheticSource syn;
    ASSERT_TRUE(syn.initialize(scfg).ok());
    auto batch = syn.read_batch(100);
    ASSERT_TRUE(batch.ok());
    ASSERT_EQ(batch.value().records.size(), 100u);

    // M01.02 SchemaValidationEngine
    ValidationConfig vcfg;
    SchemaRegistry sreg;
    InstrumentRule rel_rule;
    rel_rule.instrument_id = "RELIANCE";
    rel_rule.tick_size_str = "0.05";
    rel_rule.lot_size_str = "1";
    sreg.register_instrument_rule(rel_rule);

    SchemaValidationEngine val_engine;
    ValidationContext vctx{vcfg, sreg, "norm_int_synth"};
    auto vbatch = val_engine.validate_batch(batch.value().records, vctx, 0);
    ASSERT_EQ(vbatch.valid_count, 100u);

    // M01.03 TimestampNormalizationEngine
    TimestampNormalizationConfig tcfg;
    TimestampRegressionTracker ts_tracker;
    TimestampNormalizationEngine ts_engine;
    TimestampContext tctx{tcfg, "norm_int_synth", "M01.03", &ts_tracker};
    auto ts_list = ts_engine.normalize_batch(batch.value().records, tctx, 0);
    ASSERT_EQ(ts_list.size(), 100u);

    // M01.04 SequenceIntegrityCoordinator
    SequenceIntegrityConfig seq_cfg;
    SequenceIntegrityCoordinator seq_coord(seq_cfg);
    std::vector<SequenceIntegrityEventResult> seq_results;
    seq_results.reserve(100);
    for (std::size_t i = 0; i < batch.value().records.size(); ++i) {
        seq_results.push_back(seq_coord.process_record(batch.value().records[i], ts_list[i]));
    }

    // M01.05 EventNormalizationCoordinator
    EventNormalizationCoordinator norm_coord(
        make_test_profile_registry(), make_test_instrument_resolver());

    auto norm_batch = norm_coord.normalize_batch(
        batch.value().records, &vbatch.reports, ts_list, &seq_results, 0);

    EXPECT_EQ(norm_batch.normalized_count, 100u);
    EXPECT_EQ(norm_batch.failed_count, 0u);
    EXPECT_EQ(norm_batch.normalized_events.size(), 100u);

    for (const auto& ev : norm_batch.normalized_events) {
        EXPECT_EQ(ev.instrument_id, "EQ_NSE_RELIANCE");
        EXPECT_EQ(ev.venue_id, "NSE");
        EXPECT_EQ(ev.symbol, "RELIANCE");
        EXPECT_TRUE(ev.primary_event_time_ns.has_value());
        EXPECT_EQ(ev.normalization.mapping_profile_id, "integration_default_l3");
        EXPECT_EQ(ev.normalization.instrument_metadata_version, "2025.01.01");
    }

    const auto snap = norm_coord.metrics().snapshot();
    EXPECT_EQ(snap.global.total_records, 100u);
    EXPECT_EQ(snap.global.normalized_ok, 100u);
    EXPECT_EQ(snap.global.failed_records, 0u);
    EXPECT_EQ(snap.latency.sample_count, 100u);

    auto by_src = norm_coord.metrics().for_source("synthetic_test_01");
    ASSERT_TRUE(by_src.has_value());
    EXPECT_EQ(by_src->normalized_ok, 100u);

    auto by_inst = norm_coord.metrics().for_instrument("EQ_NSE_RELIANCE");
    ASSERT_TRUE(by_inst.has_value());
    EXPECT_EQ(by_inst->normalized_ok, 100u);

    ASSERT_TRUE(syn.close().ok());
}

TEST(EventNormalizationIntegrationTest, FullPipelineCsvAndPersistenceJsonlParquet) {
    const auto csv_path =
        (std::filesystem::temp_directory_path() / "event_norm_int_input.csv").string();
    {
        std::ofstream out(csv_path, std::ios::out | std::ios::trunc);
        ASSERT_TRUE(out.is_open());
        out << "timestamp,instrument,event_type,side,price,quantity,order_id,sequence\n";
        out << "1704067200000001000,RELIANCE,ADD,BUY,2500.05,10,ORD1,1\n";
        out << "1704067200000002000,RELIANCE,MODIFY,BUY,2500.10,15,ORD1,2\n";
        out << "1704067200000003000,RELIANCE,TRADE,BUY,2500.10,5,TRD1,3\n";
        out << "1704067200000004000,RELIANCE,CANCEL,BUY,2500.10,10,ORD1,4\n";
        out << "1704067200000005000,AAPL,ADD,SELL,185.25,20,ORD2,5\n";
    }

    SourceConfig scfg;
    scfg.source_id = "csv_historical_01";
    scfg.type = SourceType::Csv;
    scfg.path = csv_path;
    scfg.csv.has_header = true;
    scfg.csv.delimiter = ',';

    CsvSource csv;
    ASSERT_TRUE(csv.initialize(scfg).ok());
    auto batch = csv.read_batch(16);
    ASSERT_TRUE(batch.ok());
    ASSERT_EQ(batch.value().records.size(), 5u);
    ASSERT_TRUE(csv.close().ok());
    std::remove(csv_path.c_str());

    // M01.02
    ValidationConfig vcfg;
    SchemaRegistry sreg;
    InstrumentRule rel_rule;
    rel_rule.instrument_id = "RELIANCE";
    rel_rule.tick_size_str = "0.05";
    rel_rule.lot_size_str = "1";
    sreg.register_instrument_rule(rel_rule);

    InstrumentRule aapl_rule;
    aapl_rule.instrument_id = "AAPL";
    aapl_rule.tick_size_str = "0.01";
    aapl_rule.lot_size_str = "1";
    sreg.register_instrument_rule(aapl_rule);

    SchemaValidationEngine val_engine;
    ValidationContext vctx{vcfg, sreg, "norm_int_csv"};
    auto vbatch = val_engine.validate_batch(batch.value().records, vctx, 0);
    ASSERT_EQ(vbatch.valid_count, 5u);

    // M01.03
    TimestampNormalizationConfig tcfg;
    TimestampRegressionTracker ts_tracker;
    TimestampNormalizationEngine ts_engine;
    TimestampContext tctx{tcfg, "norm_int_csv", "M01.03", &ts_tracker};
    auto ts_list = ts_engine.normalize_batch(batch.value().records, tctx, 0);

    // M01.04
    SequenceIntegrityConfig seq_cfg;
    SequenceIntegrityCoordinator seq_coord(seq_cfg);
    std::vector<SequenceIntegrityEventResult> seq_results;
    for (std::size_t i = 0; i < batch.value().records.size(); ++i) {
        seq_results.push_back(seq_coord.process_record(batch.value().records[i], ts_list[i]));
    }

    // M01.05
    EventNormalizationCoordinator norm_coord(
        make_test_profile_registry(), make_test_instrument_resolver());
    auto norm_batch = norm_coord.normalize_batch(
        batch.value().records, &vbatch.reports, ts_list, &seq_results, 0);

    ASSERT_EQ(norm_batch.normalized_count, 5u);
    EXPECT_EQ(norm_batch.failed_count, 0u);

    // Verify exact integer price_ticks & quantity_units
    ASSERT_EQ(norm_batch.normalized_events[0].event_type, CanonicalEventType::AddOrder);
    const auto& add0 = std::get<AddOrderEvent>(norm_batch.normalized_events[0].payload);
    EXPECT_EQ(add0.price_ticks, 50001); // 2500.05 / 0.05
    EXPECT_EQ(add0.quantity_units, 10);
    EXPECT_EQ(add0.side, NormSide::Buy);

    ASSERT_EQ(norm_batch.normalized_events[1].event_type, CanonicalEventType::ModifyOrder);
    const auto& mod1 = std::get<ModifyOrderEvent>(norm_batch.normalized_events[1].payload);
    ASSERT_TRUE(mod1.new_price_ticks.has_value());
    EXPECT_EQ(*mod1.new_price_ticks, 50002); // 2500.10 / 0.05
    ASSERT_TRUE(mod1.new_quantity_units.has_value());
    EXPECT_EQ(*mod1.new_quantity_units, 15);

    ASSERT_EQ(norm_batch.normalized_events[2].event_type, CanonicalEventType::Trade);
    const auto& trd2 = std::get<TradeEvent>(norm_batch.normalized_events[2].payload);
    EXPECT_EQ(trd2.price_ticks, 50002);
    EXPECT_EQ(trd2.quantity_units, 5);

    ASSERT_EQ(norm_batch.normalized_events[3].event_type, CanonicalEventType::CancelOrder);
    const auto& cxl3 = std::get<CancelOrderEvent>(norm_batch.normalized_events[3].payload);
    ASSERT_TRUE(cxl3.order_id.has_value());
    EXPECT_EQ(*cxl3.order_id, "ORD1");

    ASSERT_EQ(norm_batch.normalized_events[4].event_type, CanonicalEventType::AddOrder);
    const auto& add4 = std::get<AddOrderEvent>(norm_batch.normalized_events[4].payload);
    EXPECT_EQ(norm_batch.normalized_events[4].instrument_id, "EQ_NASDAQ_AAPL");
    EXPECT_EQ(add4.price_ticks, 18525); // 185.25 / 0.01
    EXPECT_EQ(add4.quantity_units, 20);
    EXPECT_EQ(add4.side, NormSide::Sell);

    // JSONL export
    EventNormalizationReporter reporter;
    const auto jsonl_path =
        (std::filesystem::temp_directory_path() / "event_norm_events.jsonl").string();
    auto jsonl_res = reporter.export_events_jsonl(jsonl_path, norm_batch.normalized_events);
    ASSERT_TRUE(jsonl_res.ok());
    EXPECT_EQ(jsonl_res.value(), 5u);

    std::ifstream in(jsonl_path);
    ASSERT_TRUE(in.is_open());
    std::string line;
    ASSERT_TRUE(std::getline(in, line));
    auto parsed = nlohmann::json::parse(line);
    EXPECT_EQ(parsed["record_type"], "normalized_event");
    EXPECT_EQ(parsed["instrument_id"], "EQ_NSE_RELIANCE");
    EXPECT_EQ(parsed["payload"]["price_ticks"].get<std::int64_t>(), 50001);
    EXPECT_EQ(parsed["payload"]["quantity_units"].get<std::int64_t>(), 10);
    in.close();
    std::remove(jsonl_path.c_str());

    // Diagnostics JSONL export
    const auto diag_path =
        (std::filesystem::temp_directory_path() / "event_norm_diagnostics.jsonl").string();
    auto diag_res = reporter.export_diagnostics_jsonl(
        diag_path, norm_coord.diagnostics(), norm_coord.metrics().to_json());
    ASSERT_TRUE(diag_res.ok());
    EXPECT_GE(diag_res.value(), 1u);
    std::remove(diag_path.c_str());

    // Parquet export
#if defined(LOB_HAS_PARQUET) && LOB_HAS_PARQUET
    const auto pq_path =
        (std::filesystem::temp_directory_path() / "event_norm_events.parquet").string();
    auto pq_res = reporter.export_events_parquet(pq_path, norm_batch.normalized_events);
    ASSERT_TRUE(pq_res.ok()) << pq_res.error().message;
    EXPECT_EQ(pq_res.value(), 5u);

    // Read back Parquet schema and verify authoritative int64 columns for price_ticks & quantity_units
    auto infile_res = arrow::io::ReadableFile::Open(pq_path);
    ASSERT_TRUE(infile_res.ok());
    std::unique_ptr<parquet::arrow::FileReader> pq_reader;
    ASSERT_TRUE(parquet::arrow::OpenFile(*infile_res, arrow::default_memory_pool(), &pq_reader).ok());
    std::shared_ptr<arrow::Table> table;
    ASSERT_TRUE(pq_reader->ReadTable(&table).ok());
    ASSERT_EQ(table->num_rows(), 5);
    auto price_field = table->schema()->GetFieldByName("price_ticks");
    auto qty_field = table->schema()->GetFieldByName("quantity_units");
    ASSERT_NE(price_field, nullptr);
    ASSERT_NE(qty_field, nullptr);
    EXPECT_EQ(price_field->type()->id(), arrow::Type::INT64);
    EXPECT_EQ(qty_field->type()->id(), arrow::Type::INT64);
    std::remove(pq_path.c_str());
#else
    auto pq_res = reporter.export_events_parquet("unused.parquet", norm_batch.normalized_events);
    EXPECT_FALSE(pq_res.ok());
    EXPECT_EQ(pq_res.error().code, "NORM_PARQUET_DISABLED");
#endif
}

TEST(EventNormalizationIntegrationTest, DeterministicReplayAndInvalidRecordHandling) {
    auto make_rec = [](std::uint64_t seq, const std::string& inst, const std::string& etype,
                       const std::string& side, const std::string& price, const std::string& qty,
                       const std::string& oid) {
        RawMarketRecord rec;
        rec.source_id = "det_feed";
        rec.source_instrument_id = inst;
        rec.internal_instrument_id = inst;
        rec.source_sequence = seq;
        rec.raw_event_type = etype;
        rec.raw_side = side;
        rec.raw_price = price;
        rec.raw_quantity = qty;
        rec.raw_order_id = oid;
        rec.source_timestamp = static_cast<std::int64_t>(1704067200000000000LL + seq * 1000);
        return rec;
    };

    auto make_ts = [](std::int64_t ns) {
        NormalizedTimestampSet ts;
        ts.exchange_timestamp.valid = true;
        ts.exchange_timestamp.epoch_nanoseconds = ns;
        ts.receive_timestamp.valid = true;
        ts.receive_timestamp.epoch_nanoseconds = ns + 100;
        ts.ingestion_timestamp.valid = true;
        ts.ingestion_timestamp.epoch_nanoseconds = ns + 200;
        return ts;
    };

    std::vector<RawMarketRecord> records = {
        make_rec(1, "RELIANCE", "ADD", "BUY", "2500.05", "10", "O1"),
        make_rec(2, "RELIANCE", "ADD", "SELL", "2500.03", "10", "O2"),     // off-tick-grid
        make_rec(3, "UNKNOWN_SYM", "ADD", "BUY", "100.00", "10", "O3"),    // unknown instrument
        make_rec(4, "RELIANCE", "ADD", "BUY", "2500.10", "-5", "O4"),      // negative qty
        make_rec(5, "AAPL", "TRADE", "BUY", "185.50", "25", "T5")
    };

    std::vector<NormalizedTimestampSet> ts_list;
    for (const auto& r : records) {
        ts_list.push_back(make_ts(*r.source_timestamp));
    }

    // Run 1
    EventNormalizationCoordinator coord1(
        make_test_profile_registry(), make_test_instrument_resolver());
    auto batch1 = coord1.normalize_batch(records, nullptr, ts_list, nullptr, 0);

    // Run 2
    EventNormalizationCoordinator coord2(
        make_test_profile_registry(), make_test_instrument_resolver());
    auto batch2 = coord2.normalize_batch(records, nullptr, ts_list, nullptr, 0);

    ASSERT_EQ(batch1.normalized_count, 2u);
    ASSERT_EQ(batch1.failed_count, 3u);
    ASSERT_EQ(batch2.normalized_count, 2u);
    ASSERT_EQ(batch2.failed_count, 3u);

    // Exact determinism check (ignoring wall-clock latency)
    for (std::size_t i = 0; i < batch1.normalized_events.size(); ++i) {
        auto j1 = EventNormalizationReporter::event_to_json(batch1.normalized_events[i]);
        auto j2 = EventNormalizationReporter::event_to_json(batch2.normalized_events[i]);
        j1["normalization"]["normalization_latency_ns"] = 0;
        j2["normalization"]["normalization_latency_ns"] = 0;
        EXPECT_EQ(j1, j2);
    }

    // Verify specific failure codes & metrics
    EXPECT_EQ(batch1.results[1].errors.front().code, NormalizationErrorCode::PRICE_OFF_TICK_GRID);
    EXPECT_EQ(batch1.results[2].errors.front().code, NormalizationErrorCode::UNKNOWN_INSTRUMENT);
    EXPECT_EQ(batch1.results[3].errors.front().code, NormalizationErrorCode::NEGATIVE_QUANTITY);

    const auto snap = coord1.metrics().snapshot();
    EXPECT_EQ(snap.global.total_records, 5u);
    EXPECT_EQ(snap.global.normalized_ok, 2u);
    EXPECT_EQ(snap.global.failed_records, 3u);
    EXPECT_EQ(snap.global.price_off_tick_grid_count, 1u);
    EXPECT_EQ(snap.global.unknown_instrument_count, 1u);
    EXPECT_EQ(snap.global.quantity_conversion_failures, 1u);
    EXPECT_EQ(coord1.diagnostics().size(), 3u);

    // Upstream M01.02 invalid rejection & M01.04 excluded rejection
    ValidationReport bad_val;
    bad_val.status = ValidationStatus::Invalid;
    auto r_bad_val = coord1.normalize_record(records[0], &bad_val, ts_list[0], nullptr, 10);
    EXPECT_FALSE(r_bad_val.ok());

    SequenceIntegrityEventResult excluded_seq;
    excluded_seq.final_disposition = SequenceDisposition::Exclude;
    auto r_excl = coord1.normalize_record(records[0], nullptr, ts_list[0], &excluded_seq, 11);
    EXPECT_FALSE(r_excl.ok());

    EXPECT_EQ(coord1.metrics().snapshot().global.upstream_rejected_records, 2u);
}

} // namespace
