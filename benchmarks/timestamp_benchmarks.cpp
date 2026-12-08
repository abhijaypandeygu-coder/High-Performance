#include <benchmark/benchmark.h>

#include "ingestion/sources/synthetic/synthetic_source.hpp"
#include "ingestion/timestamps/engine/timestamp_normalization_engine.hpp"

namespace {

using namespace lob::ingestion::sources;
using namespace lob::ingestion::timestamps;

static void BM_TimestampNumericBatchNormalization(benchmark::State& state) {
    const std::size_t batch_size = static_cast<std::size_t>(state.range(0));

    SourceConfig scfg;
    scfg.source_id = "bm_ts";
    scfg.type = SourceType::Synthetic;
    scfg.synthetic.seed = 42;
    scfg.synthetic.event_count = batch_size;

    SyntheticSource syn;
    (void)syn.initialize(scfg);
    auto batch = syn.read_batch(batch_size).value();

    TimestampNormalizationConfig tcfg;
    tcfg.record_transformation_history = false;
    TimestampNormalizationEngine engine;
    TimestampContext ctx{tcfg, "bm_run", "M01.03", nullptr};

    for (auto _ : state) {
        auto out = engine.normalize_batch(batch.records, ctx, 0);
        benchmark::DoNotOptimize(out.size());
    }
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(batch_size));
}
BENCHMARK(BM_TimestampNumericBatchNormalization)->Arg(1000)->Arg(10000)->Arg(50000);

static void BM_TimestampIso8601TimezoneNormalization(benchmark::State& state) {
    TimezoneConverter conv;
    for (auto _ : state) {
        auto res = conv.parse_iso8601_to_utc(
            "2026-11-30T15:30:00.123456789", "Asia/Kolkata", AmbiguousTimezonePolicy::Reject);
        benchmark::DoNotOptimize(res.utc_epoch_ns);
    }
}
BENCHMARK(BM_TimestampIso8601TimezoneNormalization);

} // namespace

BENCHMARK_MAIN();
