#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <string>

#include "ingestion/sources/csv/csv_source.hpp"

namespace {

using namespace lob::ingestion::sources;
namespace fs = std::filesystem;

class CsvSourceTest : public ::testing::Test {
protected:
    void SetUp() override {
        temp_dir_ = fs::temp_directory_path() / "lob_csv_test_suite";
        fs::remove_all(temp_dir_);
        fs::create_directories(temp_dir_);
    }

    void TearDown() override {
        fs::remove_all(temp_dir_);
    }

    std::string write_file(const std::string& name, const std::string& content) {
        fs::path p = temp_dir_ / name;
        std::ofstream ofs(p, std::ios::binary);
        ofs << content;
        return p.string();
    }

    fs::path temp_dir_;
};

TEST_F(CsvSourceTest, ReadsValidCsvWithCustomMappingAndPartialFinalBatch) {
    const std::string path = write_file("valid.csv",
        "ts,sym,px,qty,sd,ev,oid,seq\n"
        "1000,AAPL,150.25,10,BUY,ADD,o1,1\n"
        "2000,AAPL,150.50,20,SELL,ADD,o2,2\n"
        "3000,AAPL,150.50,5,BUY,TRADE,o3,3\n");

    SourceConfig cfg;
    cfg.source_id = "csv_valid";
    cfg.type = SourceType::Csv;
    cfg.path = path;
    cfg.column_mapping = {
        {"timestamp", "ts"},
        {"instrument", "sym"},
        {"price", "px"},
        {"quantity", "qty"},
        {"side", "sd"},
        {"event_type", "ev"},
        {"order_id", "oid"},
        {"sequence", "seq"}
    };

    CsvSource src;
    ASSERT_TRUE(src.initialize(cfg).ok());

    auto b1 = src.read_batch(2);
    ASSERT_TRUE(b1.ok());
    EXPECT_EQ(b1.value().records.size(), 2u);
    EXPECT_FALSE(b1.value().end_of_stream);
    EXPECT_EQ(b1.value().records[0].source_instrument_id, "AAPL");
    EXPECT_EQ(b1.value().records[0].raw_price, "150.25");
    EXPECT_EQ(b1.value().records[0].source_sequence, 1u);

    auto b2 = src.read_batch(2);
    ASSERT_TRUE(b2.ok());
    EXPECT_EQ(b2.value().records.size(), 1u);
    EXPECT_TRUE(b2.value().end_of_stream);
    EXPECT_FALSE(src.has_more());

    EXPECT_EQ(src.metrics().total_records_read, 3u);
    EXPECT_EQ(src.metrics().total_batches_read, 2u);
}

TEST_F(CsvSourceTest, HandlesQuotedFieldsAndEscapedQuotesAndDelimiters) {
    const std::string path = write_file("quoted.csv",
        "timestamp;symbol;price;quantity;side;event_type\n"
        "100;\"RELIANCE;EQ\";\"2450.00\";10;BUY;\"ADD\"\n"
        "200;\"SYM\"\"Q\";2451.00;5;SELL;CANCEL\n");

    SourceConfig cfg;
    cfg.source_id = "csv_quoted";
    cfg.type = SourceType::Csv;
    cfg.path = path;
    cfg.csv.delimiter = ';';

    CsvSource src;
    ASSERT_TRUE(src.initialize(cfg).ok());
    auto b = src.read_batch(10);
    ASSERT_TRUE(b.ok());
    ASSERT_EQ(b.value().records.size(), 2u);
    EXPECT_EQ(b.value().records[0].source_instrument_id, "RELIANCE;EQ");
    EXPECT_EQ(b.value().records[1].source_instrument_id, "SYM\"Q");
}

TEST_F(CsvSourceTest, DetectsMissingFileAndEmptyFileAndMissingColumn) {
    SourceConfig missing_cfg;
    missing_cfg.source_id = "missing";
    missing_cfg.type = SourceType::Csv;
    missing_cfg.path = (temp_dir_ / "does_not_exist.csv").string();

    CsvSource s1;
    auto r1 = s1.initialize(missing_cfg);
    EXPECT_FALSE(r1.ok());
    EXPECT_EQ(r1.error().category, ErrorCategory::FileAccess);

    SourceConfig empty_cfg;
    empty_cfg.source_id = "empty";
    empty_cfg.type = SourceType::Csv;
    empty_cfg.path = write_file("empty.csv", "");

    CsvSource s2;
    auto r2 = s2.initialize(empty_cfg);
    EXPECT_FALSE(r2.ok());
    EXPECT_EQ(r2.error().code, "CSV_EMPTY_FILE");

    SourceConfig bad_col_cfg;
    bad_col_cfg.source_id = "bad_col";
    bad_col_cfg.type = SourceType::Csv;
    bad_col_cfg.path = write_file("no_price.csv", "timestamp,symbol,quantity,side,event_type\n1,A,10,BUY,ADD\n");

    CsvSource s3;
    auto r3 = s3.initialize(bad_col_cfg);
    EXPECT_FALSE(r3.ok());
    EXPECT_EQ(r3.error().code, "CSV_MISSING_REQUIRED_COLUMN");
}

TEST_F(CsvSourceTest, RejectsMalformedRowsWithoutSilentlyDiscarding) {
    const std::string path = write_file("malformed.csv",
        "timestamp,symbol,price,quantity,side,event_type\n"
        "100,AAPL,100.0,10,BUY,ADD\n"
        "200,AAPL,101.0\n"
        "300,\"UNCLOSED\n");

    SourceConfig cfg;
    cfg.source_id = "csv_malformed";
    cfg.type = SourceType::Csv;
    cfg.path = path;
    cfg.error_policy = ErrorHandlingPolicy::QuarantineAndContinue;

    CsvSource src;
    ASSERT_TRUE(src.initialize(cfg).ok());
    auto b = src.read_batch(10);
    ASSERT_TRUE(b.ok());
    EXPECT_EQ(b.value().records.size(), 1u);
    EXPECT_EQ(b.value().rejected_records.size(), 2u);
    EXPECT_EQ(src.metrics().malformed_records, 2u);
}

TEST_F(CsvSourceTest, StreamsLargeDatasetAcrossMultipleBatches) {
    fs::path p = temp_dir_ / "large.csv";
    {
        std::ofstream ofs(p);
        ofs << "timestamp,symbol,price,quantity,side,event_type\n";
        for (int i = 0; i < 10000; ++i) {
            ofs << (1000000 + i) << ",INFY,1500.00,10,BUY,ADD\n";
        }
    }

    SourceConfig cfg;
    cfg.source_id = "csv_large";
    cfg.type = SourceType::Csv;
    cfg.path = p.string();

    CsvSource src;
    ASSERT_TRUE(src.initialize(cfg).ok());

    std::size_t total = 0;
    while (src.has_more()) {
        auto b = src.read_batch(1500);
        ASSERT_TRUE(b.ok());
        total += b.value().records.size();
    }
    EXPECT_EQ(total, 10000u);
    EXPECT_EQ(src.metrics().total_records_read, 10000u);
}

} // namespace
