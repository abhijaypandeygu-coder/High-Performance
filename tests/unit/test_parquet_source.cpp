#include <gtest/gtest.h>

#ifdef LOB_HAS_PARQUET

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <parquet/arrow/writer.h>

#include <filesystem>
#include <fstream>

#include "ingestion/sources/parquet/parquet_source.hpp"

namespace {

using namespace lob::ingestion::sources;
namespace fs = std::filesystem;

class ParquetSourceTest : public ::testing::Test {
protected:
    void SetUp() override {
        temp_dir_ = fs::temp_directory_path() / "lob_parquet_test_suite";
        fs::remove_all(temp_dir_);
        fs::create_directories(temp_dir_);
    }

    void TearDown() override {
        fs::remove_all(temp_dir_);
    }

    std::string write_parquet(const std::string& filename,
                              const std::shared_ptr<arrow::Table>& table,
                              std::int64_t chunk_size = 1024) {
        fs::path p = temp_dir_ / filename;
        auto outfile = arrow::io::FileOutputStream::Open(p.string()).ValueOrDie();
        auto status = parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), outfile, chunk_size);
        EXPECT_TRUE(status.ok()) << status.ToString();
        EXPECT_TRUE(outfile->Close().ok());
        return p.string();
    }

    fs::path temp_dir_;
};

TEST_F(ParquetSourceTest, ReadsValidParquetAcrossMultipleBatches) {
    arrow::TimestampBuilder ts_b(arrow::timestamp(arrow::TimeUnit::NANO), arrow::default_memory_pool());
    arrow::StringBuilder sym_b, side_b, ev_b;
    arrow::DoubleBuilder px_b;
    arrow::Int64Builder qty_b;

    for (int i = 0; i < 10; ++i) {
        ASSERT_TRUE(ts_b.Append(1700000000000000000LL + i * 1000).ok());
        ASSERT_TRUE(sym_b.Append("AAPL").ok());
        ASSERT_TRUE(px_b.Append(150.0 + i * 0.25).ok());
        ASSERT_TRUE(qty_b.Append(10 + i).ok());
        ASSERT_TRUE(side_b.Append(i % 2 == 0 ? "BUY" : "SELL").ok());
        ASSERT_TRUE(ev_b.Append("ADD").ok());
    }

    auto schema = arrow::schema({
        arrow::field("ts", arrow::timestamp(arrow::TimeUnit::NANO)),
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

    const std::string path = write_parquet("valid.parquet", table, 4);

    SourceConfig cfg;
    cfg.source_id = "pq_valid";
    cfg.type = SourceType::Parquet;
    cfg.path = path;
    cfg.batch_size = 3;
    cfg.column_mapping = {{"timestamp", "ts"}};

    ParquetSource src;
    ASSERT_TRUE(src.initialize(cfg).ok());

    std::size_t total = 0;
    while (src.has_more()) {
        auto b = src.read_batch(3);
        ASSERT_TRUE(b.ok());
        total += b.value().records.size();
    }
    EXPECT_EQ(total, 10u);
    EXPECT_EQ(src.metrics().total_records_read, 10u);
    ASSERT_TRUE(src.close().ok());
}

TEST_F(ParquetSourceTest, RejectsNullsInRequiredFieldsAndDetectsCorruptedFile) {
    arrow::Int64Builder ts_b, qty_b;
    arrow::StringBuilder sym_b, side_b, ev_b;
    arrow::DoubleBuilder px_b;

    ASSERT_TRUE(ts_b.Append(1000).ok());
    ASSERT_TRUE(sym_b.Append("AAPL").ok());
    ASSERT_TRUE(px_b.Append(100.0).ok());
    ASSERT_TRUE(qty_b.Append(10).ok());
    ASSERT_TRUE(side_b.Append("BUY").ok());
    ASSERT_TRUE(ev_b.Append("ADD").ok());

    ASSERT_TRUE(ts_b.Append(2000).ok());
    ASSERT_TRUE(sym_b.AppendNull().ok());
    ASSERT_TRUE(px_b.Append(101.0).ok());
    ASSERT_TRUE(qty_b.Append(20).ok());
    ASSERT_TRUE(side_b.Append("SELL").ok());
    ASSERT_TRUE(ev_b.Append("ADD").ok());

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

    const std::string null_path = write_parquet("nulls.parquet", table);
    SourceConfig cfg;
    cfg.source_id = "pq_nulls";
    cfg.type = SourceType::Parquet;
    cfg.path = null_path;

    ParquetSource src;
    ASSERT_TRUE(src.initialize(cfg).ok());
    auto b = src.read_batch(10);
    ASSERT_TRUE(b.ok());
    EXPECT_EQ(b.value().records.size(), 1u);
    EXPECT_EQ(b.value().rejected_records.size(), 1u);
    EXPECT_EQ(b.value().rejected_records[0].error.code, "PARQUET_NULL_REQUIRED_FIELD");
    ASSERT_TRUE(src.close().ok());

    fs::path corrupt = temp_dir_ / "corrupt.parquet";
    {
        std::ofstream ofs(corrupt, std::ios::binary);
        ofs << "NOT_A_PARQUET_FILE";
    }
    SourceConfig bad_cfg;
    bad_cfg.source_id = "pq_corrupt";
    bad_cfg.type = SourceType::Parquet;
    bad_cfg.path = corrupt.string();

    ParquetSource bad_src;
    auto res = bad_src.initialize(bad_cfg);
    EXPECT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "PARQUET_CORRUPT_FILE");
}

} // namespace

#endif // LOB_HAS_PARQUET
