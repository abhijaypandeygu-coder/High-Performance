#include <gtest/gtest.h>
#include <filesystem>
#include <fstream>

#include "order_book/levels/price_level_manager.hpp"
#include "order_book/queues/order_queue_manager.hpp"
#include "order_book/snapshot/snapshot_manager.hpp"

using namespace lob::order_book::core;
using namespace lob::order_book::sides;
using namespace lob::order_book::levels;
using namespace lob::order_book::queues;
using namespace lob::order_book::snapshot;

TEST(SnapshotSerializationTest, DeterministicJsonChecksumAndTamperDetection) {
    BidSide bids;
    AskSide asks;
    PriceLevelManager lvl_mgr(bids, asks);
    OrderQueueManager q_mgr(lvl_mgr);
    BookStateVersionManager ver_mgr;
    SnapshotManager snap_mgr;

    ASSERT_TRUE(q_mgr.insert_order({1001, 10500, 100, 100, BookSide::Bid, {1, 0}}).ok());
    ver_mgr.commit_mutation();
    ASSERT_TRUE(q_mgr.insert_order({1002, 10500, 50, 50, BookSide::Bid, {2, 0}}).ok());
    ver_mgr.commit_mutation();

    const auto tmp_dir = std::filesystem::temp_directory_path() / "lob_m0305_test";
    std::filesystem::create_directories(tmp_dir);
    const auto path = tmp_dir / "snap_001.json";
    std::filesystem::remove(path);

    SnapshotCaptureMetadata meta{"snap_001", "INST_001", 123456789LL, "ds_1", "run_1"};
    auto save_res = snap_mgr.capture_and_save(bids, asks, ver_mgr, meta, path, true);
    ASSERT_TRUE(save_res.ok());
    EXPECT_EQ(save_res.book_state_version, 2u);

    auto loaded = snap_mgr.load(path);
    ASSERT_TRUE(loaded.ok());
    EXPECT_EQ(loaded.snapshot.book_state_version, 2u);
    ASSERT_EQ(loaded.snapshot.bids.size(), 1u);
    EXPECT_EQ(loaded.snapshot.bids[0].orders.size(), 2u);

    // Tamper file -> checksum mismatch
    {
        std::ofstream out(path, std::ios::app);
        out << "\n";
    }
    // Note: trailing newline outside JSON object doesn't change parsed JSON, so tamper a number instead
    {
        std::ifstream in(path);
        std::string txt((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
        auto pos = txt.find("10500");
        ASSERT_NE(pos, std::string::npos);
        txt.replace(pos, 5, "10501");
        std::ofstream out(path, std::ios::trunc);
        out << txt;
    }
    auto tampered = snap_mgr.load(path);
    EXPECT_FALSE(tampered.ok());
    EXPECT_EQ(tampered.error, SnapshotOpError::ChecksumMismatch);

    std::filesystem::remove_all(tmp_dir);
}

TEST(SnapshotValidationTest, DetectsAggregateOrderCountAndOrderingErrors) {
    SnapshotValidator validator;

    BookSnapshot bad_snap;
    bad_snap.instrument_id = "INST_001";
    bad_snap.bids.push_back(SnapshotPriceLevelRecord{
        10400, BookSide::Bid, 999, 1,
        {SnapshotOrderRecord{1, BookSide::Bid, 10400, 50, 50, {1, 0}}}
    });
    // Also add higher price after lower price -> ordering violation on BidSide
    bad_snap.bids.push_back(SnapshotPriceLevelRecord{
        10500, BookSide::Bid, 25, 1,
        {SnapshotOrderRecord{2, BookSide::Bid, 10500, 25, 25, {2, 0}}}
    });

    auto res = validator.validate(bad_snap);
    EXPECT_FALSE(res.ok());
    EXPECT_EQ(res.status, ValidationStatus::Invalid);
    EXPECT_GE(res.checks_failed, 2u);
}

TEST(SnapshotLoaderTest, RejectsMissingFileAndUnsupportedSchema) {
    SnapshotLoader loader;
    EXPECT_EQ(loader.load("nonexistent_snapshot_xyz.json").error, SnapshotOpError::FileNotFound);
    EXPECT_EQ(loader.parse_json_string("{bad json").error, SnapshotOpError::InvalidJson);
    EXPECT_EQ(loader.parse_json_string(R"({"format":"limit_order_book_snapshot","schema_version":99,"book_impl_version":1,"snapshot_id":"s","instrument_id":"i","book_state_version":0,"metadata":{},"bids":[],"asks":[],"integrity":{"checksum":"abc"}})").error,
              SnapshotOpError::UnsupportedSchemaVersion);
}
