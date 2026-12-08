#include "replay/checkpointing/checkpoint_integrity.hpp"
#include "replay/checkpointing/checkpoint_serializer.hpp"
#include "replay/checkpointing/checkpoint_storage.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <string>
#include <vector>

namespace lob::replay::checkpointing {
namespace {

CheckpointState make_sample_state(std::size_t num_instruments, std::size_t levels_per_side, std::size_t orders_per_level) {
    CheckpointState state;
    state.book.schema_version = 1;
    for (std::size_t i = 0; i < num_instruments; ++i) {
        InstrumentBookSnapshot inst;
        inst.instrument_id = "INST_" + std::to_string(i);
        inst.book_version = 100 + i;
        for (std::size_t l = 0; l < levels_per_side; ++l) {
            PriceLevelSnapshot bid_lvl;
            bid_lvl.price_ticks = 10000 - static_cast<std::int64_t>(l);
            PriceLevelSnapshot ask_lvl;
            ask_lvl.price_ticks = 10001 + static_cast<std::int64_t>(l);
            for (std::size_t o = 0; o < orders_per_level; ++o) {
                const std::uint64_t base_id = (i * 100000ULL) + (l * 100ULL) + o + 1ULL;
                bid_lvl.orders.push_back(BookOrderSnapshot{base_id, 0, bid_lvl.price_ticks, 50 + o, o + 1});
                ask_lvl.orders.push_back(BookOrderSnapshot{base_id + 5000000ULL, 1, ask_lvl.price_ticks, 75 + o, o + 1});
            }
            inst.bids.push_back(std::move(bid_lvl));
            inst.asks.push_back(std::move(ask_lvl));
        }
        state.book.instruments.push_back(std::move(inst));
    }
    state.clock.simulation_timestamp_ns = 1'700'000'000'123'456'789LL;
    state.clock.mode = lob::replay::clock::ReplayMode::RealTime;
    state.clock.speed = lob::replay::clock::ReplaySpeed{2, 1};
    state.clock.state = lob::replay::clock::ReplayClockState::Paused;

    state.position.last_processed_ordinal = 4242;
    state.position.next_selected_cursor = 4243;
    state.position.selected_stream_position = 8484;
    state.position.processed_event_count = 4242;
    state.position.dataset_id = "dataset_lob_01";
    state.position.window_fingerprint = "win_fp_abc";
    return state;
}

class TempDirGuard {
public:
    explicit TempDirGuard(std::string prefix) {
        const auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
        path_ = std::filesystem::temp_directory_path() / (prefix + "_" + std::to_string(nonce));
        std::filesystem::create_directories(path_);
    }
    ~TempDirGuard() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }
    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

private:
    std::filesystem::path path_;
};

TEST(CheckpointSerializationTest, EmptyBookRoundTrip) {
    BinaryCheckpointSerializer serializer;
    CheckpointState empty_state;

    auto bytes_res = serializer.serialize_state(empty_state);
    ASSERT_TRUE(bytes_res.ok());
    ASSERT_FALSE(bytes_res.value().empty());

    auto decoded_res = serializer.deserialize_state(bytes_res.value());
    ASSERT_TRUE(decoded_res.ok());
    EXPECT_EQ(decoded_res.value(), empty_state);
}

TEST(CheckpointSerializationTest, LargeMultiInstrumentBookRoundTrip) {
    BinaryCheckpointSerializer serializer;
    const auto state = make_sample_state(5, 40, 10);

    auto bytes_res = serializer.serialize_state(state);
    ASSERT_TRUE(bytes_res.ok());

    auto decoded_res = serializer.deserialize_state(bytes_res.value());
    ASSERT_TRUE(decoded_res.ok());
    EXPECT_EQ(decoded_res.value(), state);
}

TEST(CheckpointSerializationTest, RejectsTruncatedAndCorruptPayloads) {
    BinaryCheckpointSerializer serializer;
    const auto state = make_sample_state(1, 2, 2);
    auto bytes_res = serializer.serialize_state(state);
    ASSERT_TRUE(bytes_res.ok());
    const auto& valid_bytes = bytes_res.value();

    // Truncated
    std::vector<std::uint8_t> truncated(valid_bytes.begin(), valid_bytes.begin() + valid_bytes.size() / 2);
    EXPECT_FALSE(serializer.deserialize_state(truncated).ok());

    // Corrupt magic
    auto bad_magic = valid_bytes;
    bad_magic[0] = 'X';
    EXPECT_FALSE(serializer.deserialize_state(bad_magic).ok());

    // Unsupported version (bytes 8..11)
    auto bad_version = valid_bytes;
    bad_version[8] = 99;
    bad_version[9] = 0;
    bad_version[10] = 0;
    bad_version[11] = 0;
    EXPECT_FALSE(serializer.deserialize_state(bad_version).ok());

    // Trailing bytes
    auto trailing = valid_bytes;
    trailing.push_back(0xAA);
    EXPECT_FALSE(serializer.deserialize_state(trailing).ok());
}

TEST(CheckpointIntegrityTest, ComputesAndVerifiesSha256) {
    const std::vector<std::uint8_t> data = {1, 2, 3, 4, 5, 6, 7, 8};
    const std::string digest = CheckpointIntegrity::compute_sha256(data);
    EXPECT_EQ(digest.size(), 64U);
    EXPECT_TRUE(CheckpointIntegrity::verify_sha256(data, digest));

    auto tampered = data;
    tampered[3] ^= 0xFFU;
    EXPECT_FALSE(CheckpointIntegrity::verify_sha256(tampered, digest));
}

TEST(CheckpointStorageTest, AtomicPublicationListingAndCleanup) {
    TempDirGuard tmp("lob_ckpt_storage_test");
    CheckpointStorage storage(tmp.path().string());
    BinaryCheckpointSerializer serializer;

    const std::string run_id = "test_run";
    for (std::uint64_t seq = 1; seq <= 4; ++seq) {
        auto state = make_sample_state(1, 2, 1);
        state.position.last_processed_ordinal = seq * 100;
        auto bytes_res = serializer.serialize_state(state);
        ASSERT_TRUE(bytes_res.ok());

        CheckpointMetadata meta;
        meta.checkpoint_id = "ckpt_" + std::to_string(seq);
        meta.sequence_number = seq;
        meta.last_processed_ordinal = seq * 100;
        meta.dataset_id = "dataset_lob_01";

        auto save_res = storage.save_checkpoint(run_id, meta, bytes_res.value(), /*max_retained=*/2);
        ASSERT_TRUE(save_res.ok()) << save_res.error().message;
    }

    auto list_res = storage.list_checkpoints(run_id);
    ASSERT_TRUE(list_res.ok());
    ASSERT_EQ(list_res.value().size(), 2U);
    EXPECT_EQ(list_res.value()[0].sequence_number, 3U);
    EXPECT_EQ(list_res.value()[1].sequence_number, 4U);

    EXPECT_TRUE(std::filesystem::exists(storage.run_directory(run_id) / "checkpoint_index.json"));

    auto loaded_res = storage.load_checkpoint(list_res.value()[1].directory_path);
    ASSERT_TRUE(loaded_res.ok());
    EXPECT_EQ(loaded_res.value().metadata.sequence_number, 4U);
    EXPECT_TRUE(CheckpointIntegrity::verify_sha256(
        loaded_res.value().payload_bytes,
        loaded_res.value().metadata.payload_sha256));
}

TEST(CheckpointStorageTest, RejectsIncompleteAndTempDirectories) {
    TempDirGuard tmp("lob_ckpt_incomplete_test");
    CheckpointStorage storage(tmp.path().string());
    const std::string run_id = "run_inc";
    const auto run_dir = storage.run_directory(run_id);
    std::filesystem::create_directories(run_dir);

    // Create an incomplete .tmp directory
    const auto temp_ckpt = run_dir / "checkpoint_99.tmp_12345";
    std::filesystem::create_directories(temp_ckpt);
    EXPECT_TRUE(CheckpointStorage::is_incomplete_checkpoint_dir(temp_ckpt));
    EXPECT_FALSE(storage.load_checkpoint(temp_ckpt.string()).ok());

    // Create a directory missing integrity.json
    const auto partial_ckpt = run_dir / "checkpoint_100";
    std::filesystem::create_directories(partial_ckpt);
    {
        std::ofstream ofs(partial_ckpt / "state.bin", std::ios::binary);
        ofs << "abc";
    }
    EXPECT_TRUE(CheckpointStorage::is_incomplete_checkpoint_dir(partial_ckpt));
    EXPECT_FALSE(storage.load_checkpoint(partial_ckpt.string()).ok());

    auto list_res = storage.list_checkpoints(run_id);
    ASSERT_TRUE(list_res.ok());
    EXPECT_TRUE(list_res.value().empty());
}

} // namespace
} // namespace lob::replay::checkpointing
