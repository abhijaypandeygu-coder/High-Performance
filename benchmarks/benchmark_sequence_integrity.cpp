#include <benchmark/benchmark.h>

#include <cstdint>
#include <string>
#include <vector>

#include "ingestion/sequence_integrity/sequence_integrity_coordinator.hpp"

namespace {

using namespace lob::ingestion::sources;
using namespace lob::ingestion::sequence_integrity;

RawMarketRecord make_bench_record(const std::string& source_id,
                                  const std::string& instrument,
                                  std::uint64_t seq) {
    RawMarketRecord rec;
    rec.source_id = source_id;
    rec.source_instrument_id = instrument;
    rec.internal_instrument_id = instrument;
    rec.source_sequence = seq;
    rec.raw_event_type = "ADD";
    rec.raw_side = "BUY";
    rec.raw_price = "100.05";
    rec.raw_quantity = "10";
    rec.raw_order_id = "ORD" + std::to_string(seq);
    rec.source_timestamp = static_cast<std::int64_t>(1700000000000000000LL + seq * 1000);
    return rec;
}

void BM_CleanStream100k(benchmark::State& state) {
    constexpr std::size_t kEvents = 100000;
    std::vector<RawMarketRecord> records;
    records.reserve(kEvents);
    for (std::size_t i = 1; i <= kEvents; ++i) {
        records.push_back(make_bench_record("feed_a", "RELIANCE", i));
    }

    for (auto _ : state) {
        SequenceIntegrityConfig cfg;
        SequenceCoordinatorOptions opts;
        opts.max_stored_anomalies = 1024;
        opts.max_stored_gaps = 1024;
        SequenceIntegrityCoordinator coordinator(cfg, opts);

        for (const auto& rec : records) {
            auto res = coordinator.process_record(rec);
            benchmark::DoNotOptimize(res.final_disposition);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kEvents));
}

void BM_MultiScopeStream100k(benchmark::State& state) {
    constexpr std::size_t kEvents = 100000;
    const std::vector<std::string> instruments = {
        "RELIANCE", "TCS", "INFY", "HDFCBANK", "ICICIBANK",
        "SBIN", "BHARTIARTL", "ITC", "LT", "KOTAKBANK"
    };
    std::vector<RawMarketRecord> records;
    records.reserve(kEvents);
    std::vector<std::uint64_t> seqs(instruments.size(), 0);
    for (std::size_t i = 0; i < kEvents; ++i) {
        const std::size_t idx = i % instruments.size();
        records.push_back(make_bench_record("feed_multi", instruments[idx], ++seqs[idx]));
    }

    for (auto _ : state) {
        SequenceIntegrityConfig cfg;
        SequenceCoordinatorOptions opts;
        opts.max_stored_anomalies = 1024;
        opts.max_stored_gaps = 1024;
        SequenceIntegrityCoordinator coordinator(cfg, opts);

        for (const auto& rec : records) {
            auto res = coordinator.process_record(rec);
            benchmark::DoNotOptimize(res.final_disposition);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kEvents));
}

void BM_DuplicateHeavyStream100k(benchmark::State& state) {
    constexpr std::size_t kEvents = 100000;
    std::vector<RawMarketRecord> records;
    records.reserve(kEvents);
    std::uint64_t seq = 0;
    for (std::size_t i = 0; i < kEvents; ++i) {
        if (i % 4 != 3 || seq == 0) {
            ++seq;
        }
        records.push_back(make_bench_record("feed_dup", "RELIANCE", seq));
    }

    for (auto _ : state) {
        SequenceIntegrityConfig cfg;
        SequenceCoordinatorOptions opts;
        opts.max_stored_anomalies = 1024;
        opts.max_stored_gaps = 1024;
        SequenceIntegrityCoordinator coordinator(cfg, opts);

        for (const auto& rec : records) {
            auto res = coordinator.process_record(rec);
            benchmark::DoNotOptimize(res.final_disposition);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kEvents));
}

void BM_GapHeavyStream100k(benchmark::State& state) {
    constexpr std::size_t kEvents = 100000;
    std::vector<RawMarketRecord> records;
    records.reserve(kEvents);
    std::uint64_t seq = 0;
    for (std::size_t i = 0; i < kEvents; ++i) {
        seq += (i % 10 == 0 && i > 0) ? 5 : 1;
        records.push_back(make_bench_record("feed_gap", "RELIANCE", seq));
    }

    for (auto _ : state) {
        SequenceIntegrityConfig cfg;
        SequenceCoordinatorOptions opts;
        opts.max_stored_anomalies = 1024;
        opts.max_stored_gaps = 1024;
        SequenceIntegrityCoordinator coordinator(cfg, opts);

        for (const auto& rec : records) {
            auto res = coordinator.process_record(rec);
            benchmark::DoNotOptimize(res.final_disposition);
        }
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kEvents));
}

BENCHMARK(BM_CleanStream100k)->Unit(benchmark::kMillisecond);
BENCHMARK(BM_MultiScopeStream100k)->Unit(benchmark::kMillisecond);
BENCHMARK(BM_DuplicateHeavyStream100k)->Unit(benchmark::kMillisecond);
BENCHMARK(BM_GapHeavyStream100k)->Unit(benchmark::kMillisecond);

} // namespace

BENCHMARK_MAIN();
