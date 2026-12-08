#include <benchmark/benchmark.h>

#include <filesystem>
#include <fstream>

#include "ingestion/sources/csv/csv_source.hpp"
#include "ingestion/sources/synthetic/synthetic_source.hpp"
#ifdef LOB_HAS_PARQUET
#include <arrow/api.h>
#include <arrow/io/api.h>
#include <parquet/arrow/writer.h>
#include "ingestion/sources/parquet/parquet_source.hpp"
#endif

namespace {

using namespace lob::ingestion::sources;
namespace fs = std::filesystem;

static void BM_SyntheticBatchGeneration(benchmark::State& state) {
    const std::size_t batch_size = static_cast<std::size_t>(state.range(0));
    SourceConfig cfg;
    cfg.source_id = "bm_synth";
    cfg.type = SourceType::Synthetic;
    cfg.synthetic.seed = 42;
    cfg.synthetic.event_count = 100000;
    cfg.synthetic.scenario = "normal";

    for (auto _ : state) {
        SyntheticSource src;
        (void)src.initialize(cfg);
        std::size_t total = 0;
        while (src.has_more()) {
            auto b = src.read_batch(batch_size);
            total += b.value().records.size();
        }
        benchmark::DoNotOptimize(total);
        (void)src.close();
    }
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * 100000);
}
BENCHMARK(BM_SyntheticBatchGeneration)->Arg(1000)->Arg(10000)->Arg(50000);

static void BM_CsvStreamingRead(benchmark::State& state) {
    const std::size_t batch_size = static_cast<std::size_t>(state.range(0));
    fs::path tmp = fs::temp_directory_path() / "lob_bm_csv.csv";
    {
        std::ofstream ofs(tmp);
        ofs << "timestamp,symbol,price,quantity,side,event_type\n";
        for (int i = 0; i < 50000; ++i) {
            ofs << (1700000000000000000LL + i * 1000) << ",RELIANCE.NS,2450.50,100,BUY,ADD\n";
        }
    }

    SourceConfig cfg;
    cfg.source_id = "bm_csv";
    cfg.type = SourceType::Csv;
    cfg.path = tmp.string();

    for (auto _ : state) {
        CsvSource src;
        (void)src.initialize(cfg);
        std::size_t total = 0;
        while (src.has_more()) {
            auto b = src.read_batch(batch_size);
            total += b.value().records.size();
        }
        benchmark::DoNotOptimize(total);
        (void)src.close();
    }
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * 50000);
    fs::remove(tmp);
}
BENCHMARK(BM_CsvStreamingRead)->Arg(1000)->Arg(10000);

#ifdef LOB_HAS_PARQUET
static void BM_ParquetBatchRead(benchmark::State& state) {
    const std::size_t batch_size = static_cast<std::size_t>(state.range(0));
    fs::path tmp = fs::temp_directory_path() / "lob_bm_parquet.parquet";
    {
        arrow::Int64Builder ts_b, qty_b;
        arrow::StringBuilder sym_b, side_b, ev_b;
        arrow::DoubleBuilder px_b;
        for (int i = 0; i < 50000; ++i) {
            (void)ts_b.Append(1700000000000000000LL + i * 1000);
            (void)sym_b.Append("AAPL");
            (void)px_b.Append(150.25);
            (void)qty_b.Append(100);
            (void)side_b.Append("BUY");
            (void)ev_b.Append("ADD");
        }
        auto schema = arrow::schema({
            arrow::field("timestamp", arrow::int64()),
            arrow::field("symbol", arrow::utf8()),
            arrow::field("price", arrow::float64()),
            arrow::field("quantity", arrow::int64()),
            arrow::field("side", arrow::utf8()),
            arrow::field("event_type", arrow::utf8())
        });
        auto table = arrow::Table::Make(schema, {
            ts_b.Finish().ValueOrDie(),
            sym_b.Finish().ValueOrDie(),
            px_b.Finish().ValueOrDie(),
            qty_b.Finish().ValueOrDie(),
            side_b.Finish().ValueOrDie(),
            ev_b.Finish().ValueOrDie()
        });
        auto out = arrow::io::FileOutputStream::Open(tmp.string()).ValueOrDie();
        (void)parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out, 10000);
        (void)out->Close();
    }

    SourceConfig cfg;
    cfg.source_id = "bm_parquet";
    cfg.type = SourceType::Parquet;
    cfg.path = tmp.string();
    cfg.batch_size = batch_size;

    for (auto _ : state) {
        ParquetSource src;
        (void)src.initialize(cfg);
        std::size_t total = 0;
        while (src.has_more()) {
            auto b = src.read_batch(batch_size);
            total += b.value().records.size();
        }
        benchmark::DoNotOptimize(total);
        (void)src.close();
    }
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * 50000);
    fs::remove(tmp);
}
BENCHMARK(BM_ParquetBatchRead)->Arg(5000)->Arg(25000);
#endif

} // namespace

BENCHMARK_MAIN();
