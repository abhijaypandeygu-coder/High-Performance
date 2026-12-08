#include <benchmark/benchmark.h>

#include "ingestion/sources/synthetic/synthetic_source.hpp"
#include "ingestion/validation/engine/schema_validation_engine.hpp"

namespace {

using namespace lob::ingestion::sources;
using namespace lob::ingestion::validation;

static void BM_SchemaValidationBatch(benchmark::State& state) {
    const std::size_t batch_size = static_cast<std::size_t>(state.range(0));

    SourceConfig scfg;
    scfg.source_id = "bm_synth";
    scfg.type = SourceType::Synthetic;
    scfg.synthetic.seed = 42;
    scfg.synthetic.event_count = batch_size;
    scfg.synthetic.instrument = "RELIANCE";
    scfg.synthetic.tick_size = 0.05;
    scfg.synthetic.lot_size = 1;
    scfg.synthetic.initial_price_ticks = 49000;

    SyntheticSource syn;
    (void)syn.initialize(scfg);
    auto batch = syn.read_batch(batch_size).value();

    ValidationConfig vcfg;
    SchemaRegistry sreg;
    InstrumentRule rel;
    rel.instrument_id = "RELIANCE";
    rel.tick_size_str = "0.05";
    rel.lot_size_str = "1";
    sreg.register_instrument_rule(rel);

    SchemaValidationEngine engine;
    ValidationContext ctx{vcfg, sreg, "bm_run"};

    for (auto _ : state) {
        auto rep = engine.validate_batch(batch.records, ctx, 0);
        benchmark::DoNotOptimize(rep.valid_count);
    }
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(batch_size));
}
BENCHMARK(BM_SchemaValidationBatch)->Arg(1000)->Arg(10000)->Arg(50000);

} // namespace

BENCHMARK_MAIN();
