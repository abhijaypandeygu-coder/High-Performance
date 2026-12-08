#include <benchmark/benchmark.h>

#include "ingestion/data_quality/data_quality_coordinator.hpp"

namespace {

using namespace lob::ingestion::data_quality;

static void BM_DataQualityAggregation100k(benchmark::State& state) {
    const std::size_t n = static_cast<std::size_t>(state.range(0));

    for (auto _ : state) {
        DataQualityCoordinator dq;
        dq.begin_run("bm_dq", {"src1"}, {"RELIANCE"}, {{"seed", 42}});
        lob::ingestion::validation::ValidationReport vrep;
        vrep.source_id = "src1";
        vrep.instrument_id = "RELIANCE";
        vrep.canonical_action_name = "ADD";
        vrep.status = lob::ingestion::validation::ValidationStatus::Valid;

        lob::ingestion::timestamps::NormalizedTimestampSet ts;
        ts.source_id = "src1";
        ts.exchange_timestamp.valid = true;
        ts.exchange_timestamp.epoch_nanoseconds = 1700000000000000000LL;
        ts.ingestion_timestamp.valid = true;
        ts.ingestion_timestamp.epoch_nanoseconds = 1700000000001000000LL;

        for (std::size_t i = 0; i < n; ++i) {
            dq.observe_validation(vrep);
            dq.observe_timestamp(ts);
        }
        lob::ingestion::sequence_integrity::SequenceIntegrityReportBundle bundle;
        auto m = dq.finalize_run("ds_bm", "bm", "./", bundle);
        benchmark::DoNotOptimize(m.record_counts.total_received);
    }
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(n));
}
BENCHMARK(BM_DataQualityAggregation100k)->Arg(100000);

} // namespace

BENCHMARK_MAIN();
