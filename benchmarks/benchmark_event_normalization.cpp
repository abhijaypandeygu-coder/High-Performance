#include <benchmark/benchmark.h>

#include <cstdint>
#include <string>
#include <vector>

#include "ingestion/event_normalization/event_normalization_coordinator.hpp"

namespace {

using namespace lob::ingestion::sources;
using namespace lob::ingestion::timestamps;
using namespace lob::ingestion::validation;
using namespace lob::ingestion::event_normalization;
using NormSide = lob::ingestion::event_normalization::CanonicalSide;

MappingProfileRegistry make_bench_profiles() {
    MappingProfileRegistry reg;
    MappingProfile p;
    p.profile_id = "bench_l3";
    p.version = "1.0.0";
    p.case_insensitive_matching = true;
    p.is_l3_feed = true;
    p.event_actions = {
        {"ADD", CanonicalEventType::AddOrder},
        {"CANCEL", CanonicalEventType::CancelOrder},
        {"MODIFY", CanonicalEventType::ModifyOrder},
        {"TRADE", CanonicalEventType::Trade},
        {"SNAPSHOT", CanonicalEventType::DepthSnapshot}
    };
    p.side_mapping = {
        {"BUY", NormSide::Buy},
        {"SELL", NormSide::Sell}
    };
    p.book_side_mapping = {
        {"BID", NormSide::Buy},
        {"ASK", NormSide::Sell}
    };
    p.aggressor_side_mapping = {
        {"BUY", AggressorSide::BuyerInitiated},
        {"SELL", AggressorSide::SellerInitiated},
        {"UNKNOWN", AggressorSide::Unknown}
    };
    p.trade_condition_mapping = {
        {"REGULAR", TradeCondition::Regular}
    };
    p.cancellation_semantics_mapping = {
        {"FULL", CancellationSemantics::Full},
        {"PARTIAL", CancellationSemantics::Partial}
    };
    p.modification_semantics_mapping = {
        {"IN_PLACE", ModificationSemantics::InPlace}
    };
    (void)reg.register_profile(p);
    return reg;
}

InstrumentIdResolver make_bench_instruments(const std::vector<std::pair<std::string, std::string>>& specs) {
    InstrumentIdResolver resolver;
    for (const auto& [sym, tick] : specs) {
        InstrumentReference ref;
        ref.instrument_id = "EQ_BENCH_" + sym;
        ref.venue_id = "BENCH";
        ref.symbol = sym;
        ref.asset_class = "EQUITY";
        ref.instrument_type = "SPOT";
        ref.currency = "USD";
        ref.tick_size_str = tick;
        ref.tick_size = DecimalValue::parse(tick).first.value();
        ref.lot_size_str = "1";
        ref.lot_size = DecimalValue::parse("1").first.value();
        ref.minimum_quantity_increment = 1;
        ref.contract_multiplier_str = "1";
        ref.contract_multiplier = DecimalValue::parse("1").first.value();
        (void)resolver.register_instrument(ref);

        InstrumentAlias alias;
        alias.alias_symbol = sym;
        alias.instrument_id = ref.instrument_id;
        (void)resolver.register_alias(alias);
    }
    return resolver;
}

NormalizedTimestampSet make_bench_ts(std::int64_t ns) {
    NormalizedTimestampSet ts;
    ts.exchange_timestamp.valid = true;
    ts.exchange_timestamp.epoch_nanoseconds = ns;
    ts.receive_timestamp.valid = true;
    ts.receive_timestamp.epoch_nanoseconds = ns + 50;
    ts.ingestion_timestamp.valid = true;
    ts.ingestion_timestamp.epoch_nanoseconds = ns + 100;
    return ts;
}

void BM_NormalizeAddOrder100k(benchmark::State& state) {
    constexpr std::size_t kEvents = 100000;
    std::vector<RawMarketRecord> records;
    std::vector<NormalizedTimestampSet> ts_list;
    records.reserve(kEvents);
    ts_list.reserve(kEvents);

    for (std::size_t i = 0; i < kEvents; ++i) {
        RawMarketRecord rec;
        rec.source_id = "bench_feed";
        rec.source_instrument_id = "RELIANCE";
        rec.internal_instrument_id = "RELIANCE";
        rec.source_sequence = i + 1;
        rec.raw_event_type = "ADD";
        rec.raw_side = (i % 2 == 0) ? "BUY" : "SELL";
        rec.raw_price = "2500.05";
        rec.raw_quantity = "10";
        rec.raw_order_id = "O" + std::to_string(i + 1);
        records.push_back(std::move(rec));
        ts_list.push_back(make_bench_ts(1704067200000000000LL + static_cast<std::int64_t>(i) * 100));
    }

    auto profiles = make_bench_profiles();
    auto instruments = make_bench_instruments({{"RELIANCE", "0.05"}});

    for (auto _ : state) {
        EventNormalizationCoordinator coord(profiles, instruments);
        for (std::size_t i = 0; i < kEvents; ++i) {
            auto res = coord.normalize_record(records[i], nullptr, ts_list[i], nullptr, i);
            benchmark::DoNotOptimize(res.status);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kEvents));
}

void BM_NormalizeMixedEventTypes100k(benchmark::State& state) {
    constexpr std::size_t kEvents = 100000;
    std::vector<RawMarketRecord> records;
    std::vector<NormalizedTimestampSet> ts_list;
    records.reserve(kEvents);
    ts_list.reserve(kEvents);

    const char* types[4] = {"ADD", "MODIFY", "TRADE", "CANCEL"};
    for (std::size_t i = 0; i < kEvents; ++i) {
        RawMarketRecord rec;
        rec.source_id = "bench_mixed";
        rec.source_instrument_id = "RELIANCE";
        rec.internal_instrument_id = "RELIANCE";
        rec.source_sequence = i + 1;
        rec.raw_event_type = types[i % 4];
        rec.raw_side = (i % 2 == 0) ? "BUY" : "SELL";
        rec.raw_price = "2500.10";
        rec.raw_quantity = "25";
        rec.raw_order_id = "O" + std::to_string(i + 1);
        records.push_back(std::move(rec));
        ts_list.push_back(make_bench_ts(1704067200000000000LL + static_cast<std::int64_t>(i) * 100));
    }

    auto profiles = make_bench_profiles();
    auto instruments = make_bench_instruments({{"RELIANCE", "0.05"}});

    for (auto _ : state) {
        EventNormalizationCoordinator coord(profiles, instruments);
        for (std::size_t i = 0; i < kEvents; ++i) {
            auto res = coord.normalize_record(records[i], nullptr, ts_list[i], nullptr, i);
            benchmark::DoNotOptimize(res.status);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kEvents));
}

void BM_NormalizeMultiInstrument100k(benchmark::State& state) {
    constexpr std::size_t kEvents = 100000;
    const std::vector<std::pair<std::string, std::string>> specs = {
        {"RELIANCE", "0.05"}, {"AAPL", "0.01"}, {"MSFT", "0.01"}, {"ESM25", "0.25"},
        {"TCS", "0.05"}, {"INFY", "0.05"}, {"NVDA", "0.01"}, {"AMZN", "0.01"}
    };
    const std::vector<std::string> prices = {
        "2500.05", "185.25", "410.50", "5200.75",
        "3800.10", "1500.25", "920.01", "178.40"
    };

    std::vector<RawMarketRecord> records;
    std::vector<NormalizedTimestampSet> ts_list;
    records.reserve(kEvents);
    ts_list.reserve(kEvents);

    for (std::size_t i = 0; i < kEvents; ++i) {
        const std::size_t idx = i % specs.size();
        RawMarketRecord rec;
        rec.source_id = "bench_multi";
        rec.source_instrument_id = specs[idx].first;
        rec.internal_instrument_id = specs[idx].first;
        rec.source_sequence = i + 1;
        rec.raw_event_type = "ADD";
        rec.raw_side = (i % 2 == 0) ? "BUY" : "SELL";
        rec.raw_price = prices[idx];
        rec.raw_quantity = "10";
        rec.raw_order_id = "O" + std::to_string(i + 1);
        records.push_back(std::move(rec));
        ts_list.push_back(make_bench_ts(1704067200000000000LL + static_cast<std::int64_t>(i) * 100));
    }

    auto profiles = make_bench_profiles();
    auto instruments = make_bench_instruments(specs);

    for (auto _ : state) {
        EventNormalizationCoordinator coord(profiles, instruments);
        for (std::size_t i = 0; i < kEvents; ++i) {
            auto res = coord.normalize_record(records[i], nullptr, ts_list[i], nullptr, i);
            benchmark::DoNotOptimize(res.status);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kEvents));
}

void BM_NormalizeDepthSnapshot10k(benchmark::State& state) {
    constexpr std::size_t kSnapshots = 10000;
    const std::string snap_meta =
        R"({"snapshot_type":"FullDepth","snapshot_completeness":"Complete","bids":[)"
        R"({"price":"100.00","quantity":"50"},{"price":"99.95","quantity":"60"},)"
        R"({"price":"99.90","quantity":"70"},{"price":"99.85","quantity":"80"},)"
        R"({"price":"99.80","quantity":"90"}],"asks":[)"
        R"({"price":"100.05","quantity":"55"},{"price":"100.10","quantity":"65"},)"
        R"({"price":"100.15","quantity":"75"},{"price":"100.20","quantity":"85"},)"
        R"({"price":"100.25","quantity":"95"}]})";

    std::vector<RawMarketRecord> records;
    std::vector<NormalizedTimestampSet> ts_list;
    records.reserve(kSnapshots);
    ts_list.reserve(kSnapshots);

    for (std::size_t i = 0; i < kSnapshots; ++i) {
        RawMarketRecord rec;
        rec.source_id = "bench_snap";
        rec.source_instrument_id = "RELIANCE";
        rec.internal_instrument_id = "RELIANCE";
        rec.source_sequence = i + 1;
        rec.raw_event_type = "SNAPSHOT";
        rec.source_metadata = snap_meta;
        records.push_back(std::move(rec));
        ts_list.push_back(make_bench_ts(1704067200000000000LL + static_cast<std::int64_t>(i) * 1000));
    }

    auto profiles = make_bench_profiles();
    auto instruments = make_bench_instruments({{"RELIANCE", "0.05"}});

    for (auto _ : state) {
        EventNormalizationCoordinator coord(profiles, instruments);
        for (std::size_t i = 0; i < kSnapshots; ++i) {
            auto res = coord.normalize_record(records[i], nullptr, ts_list[i], nullptr, i);
            benchmark::DoNotOptimize(res.status);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kSnapshots));
}

BENCHMARK(BM_NormalizeAddOrder100k)->Unit(benchmark::kMillisecond);
BENCHMARK(BM_NormalizeMixedEventTypes100k)->Unit(benchmark::kMillisecond);
BENCHMARK(BM_NormalizeMultiInstrument100k)->Unit(benchmark::kMillisecond);
BENCHMARK(BM_NormalizeDepthSnapshot10k)->Unit(benchmark::kMillisecond);

} // namespace

BENCHMARK_MAIN();
