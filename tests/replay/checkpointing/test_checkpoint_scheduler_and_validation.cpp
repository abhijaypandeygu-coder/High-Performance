#include "replay/checkpointing/checkpoint_manager.hpp"
#include "replay/checkpointing/checkpoint_restorer.hpp"
#include "replay/checkpointing/checkpoint_scheduler.hpp"
#include "replay/checkpointing/checkpoint_serializer.hpp"
#include "replay/checkpointing/checkpoint_validator.hpp"
#include "replay/checkpointing/checkpoint_integrity.hpp"

#include <gtest/gtest.h>

#include <filesystem>
#include <string>

namespace lob::replay::checkpointing {
namespace {

class MockStateProvider final : public IReplayStateProvider {
public:
    explicit MockStateProvider(ReplayClockSnapshot initial = {}) : state_(initial) {}

    lob::ingestion::sources::Result<ReplayClockSnapshot> capture_clock_snapshot() const override {
        return lob::ingestion::sources::Result<ReplayClockSnapshot>::success(state_);
    }

    lob::ingestion::sources::Result<bool> restore_clock_snapshot(const ReplayClockSnapshot& snapshot) override {
        if (fail_restore) {
            lob::ingestion::sources::SourceError err;
            err.code = "WRITE_FAILED";
            err.category = lob::ingestion::sources::ErrorCategory::Internal;
            err.message = "Simulated clock restore failure";
            return lob::ingestion::sources::Result<bool>::failure(std::move(err));
        }
        state_ = snapshot;
        return lob::ingestion::sources::Result<bool>::success(true);
    }

    ReplayClockSnapshot state_;
    bool fail_restore{false};
};

class MockPositionProvider final : public IReplayPositionProvider {
public:
    explicit MockPositionProvider(ReplayPositionSnapshot initial = {}) : pos_(std::move(initial)) {}

    lob::ingestion::sources::Result<ReplayPositionSnapshot> capture_position_snapshot() const override {
        return lob::ingestion::sources::Result<ReplayPositionSnapshot>::success(pos_);
    }

    lob::ingestion::sources::Result<bool> restore_position_snapshot(const ReplayPositionSnapshot& snapshot) override {
        if (fail_restore) {
            lob::ingestion::sources::SourceError err;
            err.code = "WRITE_FAILED";
            err.category = lob::ingestion::sources::ErrorCategory::Internal;
            err.message = "Simulated position restore failure";
            return lob::ingestion::sources::Result<bool>::failure(std::move(err));
        }
        pos_ = snapshot;
        return lob::ingestion::sources::Result<bool>::success(true);
    }

    ReplayPositionSnapshot pos_;
    bool fail_restore{false};
};

TEST(CheckpointSchedulerTest, EventCountAndDuplicatePrevention) {
    CheckpointConfig cfg;
    cfg.interval_mode = CheckpointIntervalMode::EventCount;
    cfg.event_interval = 100;

    CheckpointScheduler scheduler(cfg);
    EXPECT_FALSE(scheduler.evaluate(50, 1000).should_checkpoint);
    EXPECT_TRUE(scheduler.evaluate(100, 2000).should_checkpoint);

    scheduler.mark_checkpoint_taken(100, 2000);
    // Duplicate trigger at same ordinal must be prevented.
    EXPECT_FALSE(scheduler.evaluate(100, 2500).should_checkpoint);
    EXPECT_FALSE(scheduler.evaluate(150, 3000).should_checkpoint);
    EXPECT_TRUE(scheduler.evaluate(200, 4000).should_checkpoint);
}

TEST(CheckpointSchedulerTest, SimulationTimeAndManualSafeBoundary) {
    CheckpointConfig cfg;
    cfg.interval_mode = CheckpointIntervalMode::SimulationTime;
    cfg.simulation_time_interval_ns = 1'000'000ULL;

    CheckpointScheduler scheduler(cfg);
    EXPECT_FALSE(scheduler.evaluate(1, 500'000).should_checkpoint);
    EXPECT_TRUE(scheduler.evaluate(2, 1'000'000).should_checkpoint);
    scheduler.mark_checkpoint_taken(2, 1'000'000);

    EXPECT_FALSE(scheduler.evaluate(3, 1'500'000).should_checkpoint);
    scheduler.request_manual_checkpoint("user_request");
    // Not at safe boundary -> must not trigger.
    EXPECT_FALSE(scheduler.evaluate(3, 1'500'000, false).should_checkpoint);
    // At safe boundary -> triggers.
    auto decision = scheduler.evaluate(3, 1'500'000, true);
    EXPECT_TRUE(decision.should_checkpoint);
    EXPECT_EQ(decision.reason, "user_request");
}

TEST(CheckpointValidatorTest, FailureModes) {
    CheckpointValidator validator;
    ReplayCompatibilityContext ctx;
    ctx.dataset_id = "ds1";
    ctx.dataset_fingerprint = "fp1";
    ctx.ordering_policy_id = "ord1";
    ctx.window_config_fingerprint = "win1";
    ctx.book_schema_version = 1;

    // 1. Missing directory
    auto missing_res = validator.validate_checkpoint_directory(
        "nonexistent_ckpt_dir_12345", ctx, true);
    EXPECT_FALSE(missing_res.is_valid);
    EXPECT_EQ(missing_res.status, CheckpointValidationStatus::Invalid);

    // 2. Incomplete temp directory
    const auto tmp_dir = std::filesystem::temp_directory_path() / "ckpt_incomplete_test.tmp";
    std::filesystem::create_directories(tmp_dir);
    auto inc_res = validator.validate_checkpoint_directory(tmp_dir.string(), ctx, true);
    EXPECT_FALSE(inc_res.is_valid);
    EXPECT_EQ(inc_res.status, CheckpointValidationStatus::Incomplete);
    std::filesystem::remove_all(tmp_dir);

    // Prepare a valid payload
    CheckpointState state;
    InstrumentBookSnapshot inst;
    inst.instrument_id = "AAPL";
    inst.bids.push_back(PriceLevelSnapshot{10000, {BookOrderSnapshot{1, 0, 10000, 10, 1}}});
    state.book.instruments.push_back(inst);

    BinaryCheckpointSerializer serializer;
    auto bytes_res = serializer.serialize_state(state);
    ASSERT_TRUE(bytes_res.ok());
    const auto& bytes = bytes_res.value();

    CheckpointMetadata meta;
    meta.checkpoint_id = "ckpt_1";
    meta.format_version = 1;
    meta.creation_status = CheckpointCompletionStatus::Complete;
    meta.dataset_id = "ds1";
    meta.dataset_fingerprint = "fp1";
    meta.ordering_policy_id = "ord1";
    meta.window_config_fingerprint = "win1";
    meta.book_schema_version = 1;
    meta.payload_size_bytes = bytes.size();
    meta.payload_sha256 = CheckpointIntegrity::compute_sha256(bytes);

    EXPECT_TRUE(validator.validate_checkpoint(meta, bytes, ctx, true).is_valid);

    // 3. Corrupt payload (SHA-256 mismatch)
    auto corrupt_bytes = bytes;
    corrupt_bytes.back() ^= 0xFF;
    auto corrupt_res = validator.validate_checkpoint(meta, corrupt_bytes, ctx, true);
    EXPECT_FALSE(corrupt_res.is_valid);
    EXPECT_EQ(corrupt_res.status, CheckpointValidationStatus::Invalid);

    // 4. Unsupported version
    auto bad_ver = meta;
    bad_ver.format_version = 99;
    auto ver_res = validator.validate_checkpoint(bad_ver, bytes, ctx, true);
    EXPECT_FALSE(ver_res.is_valid);
    EXPECT_EQ(ver_res.status, CheckpointValidationStatus::UnsupportedVersion);

    // 5. Incompatible dataset
    auto bad_ds = meta;
    bad_ds.dataset_id = "other_ds";
    auto incompat_res = validator.validate_checkpoint(bad_ds, bytes, ctx, true);
    EXPECT_FALSE(incompat_res.is_valid);
    EXPECT_EQ(incompat_res.status, CheckpointValidationStatus::Incompatible);

    auto warn_res = validator.validate_checkpoint(bad_ds, bytes, ctx, false);
    EXPECT_TRUE(warn_res.is_valid);
    EXPECT_EQ(warn_res.status, CheckpointValidationStatus::ValidWithWarnings);
}

TEST(CheckpointRestorerTest, PrepareThenCommitRollbackSafety) {
    BookSnapshot initial_book;
    InstrumentBookSnapshot init_inst;
    init_inst.instrument_id = "MSFT";
    init_inst.bids.push_back(PriceLevelSnapshot{20000, {BookOrderSnapshot{10, 0, 20000, 5, 1}}});
    initial_book.instruments.push_back(init_inst);

    InMemoryBookAdapter book_adapter(initial_book);
    MockStateProvider state_provider(ReplayClockSnapshot{
        100, lob::replay::clock::ReplayMode{}, {2, 1}, lob::replay::clock::ReplayClockState::Paused});
    MockPositionProvider pos_provider(ReplayPositionSnapshot{10, 11, 10, 10, "ds1", "win1"});

    // Target checkpoint state
    CheckpointState target_state;
    InstrumentBookSnapshot target_inst;
    target_inst.instrument_id = "AAPL";
    target_inst.asks.push_back(PriceLevelSnapshot{15000, {BookOrderSnapshot{20, 1, 15000, 8, 2}}});
    target_state.book.instruments.push_back(target_inst);
    target_state.clock = ReplayClockSnapshot{
        500, lob::replay::clock::ReplayMode::RealTime, {1, 1}, lob::replay::clock::ReplayClockState::Paused};
    target_state.position = ReplayPositionSnapshot{50, 51, 50, 50, "ds1", "win1"};

    BinaryCheckpointSerializer serializer;
    auto bytes_res = serializer.serialize_state(target_state);
    ASSERT_TRUE(bytes_res.ok());

    CheckpointMetadata meta;
    meta.checkpoint_id = "ckpt_target";
    meta.format_version = 1;
    meta.creation_status = CheckpointCompletionStatus::Complete;
    meta.dataset_id = "ds1";
    meta.window_config_fingerprint = "win1";
    meta.payload_size_bytes = bytes_res.value().size();
    meta.payload_sha256 = CheckpointIntegrity::compute_sha256(bytes_res.value());

    CheckpointValidator validator;
    CheckpointRestorer restorer(&book_adapter, &state_provider, &pos_provider, &serializer, &validator);

    // Inject failure on position restore -> book and clock must roll back!
    pos_provider.fail_restore = true;
    ReplayCompatibilityContext ctx;
    ctx.dataset_id = "ds1";
    ctx.window_config_fingerprint = "win1";

    auto res = restorer.restore(meta, bytes_res.value(), ctx, true);
    EXPECT_FALSE(res.ok());
    EXPECT_EQ(book_adapter.current_snapshot(), initial_book);
    EXPECT_EQ(state_provider.state_.simulation_timestamp_ns, 100);
    EXPECT_EQ(pos_provider.pos_.last_processed_ordinal, 10U);
}

TEST(CheckpointManagerTest, CreateValidateRestoreAndFailurePolicy) {
    const auto root = std::filesystem::temp_directory_path() / "lob_ckpt_mgr_test";
    std::filesystem::remove_all(root);

    CheckpointConfig cfg;
    cfg.checkpoint_dir = root.string();
    cfg.failure_policy = CheckpointFailurePolicy::PauseAndReport;

    ReplayCompatibilityContext ctx;
    ctx.dataset_id = "ds_mgr";
    ctx.window_config_fingerprint = "win_mgr";

    BookSnapshot book;
    InstrumentBookSnapshot inst;
    inst.instrument_id = "NVDA";
    inst.bids.push_back(PriceLevelSnapshot{30000, {BookOrderSnapshot{1, 0, 30000, 12, 1}}});
    book.instruments.push_back(inst);

    InMemoryBookAdapter book_adapter(book);
    MockStateProvider state_provider(ReplayClockSnapshot{
        9000, lob::replay::clock::ReplayMode::RealTime, {1, 1}, lob::replay::clock::ReplayClockState::Paused});
    MockPositionProvider pos_provider(ReplayPositionSnapshot{42, 43, 42, 42, "ds_mgr", "win_mgr"});

    CheckpointManager mgr(cfg, "run_1", ctx, &book_adapter, &state_provider, &pos_provider);
    auto create_res = mgr.create_checkpoint(CheckpointRequest{"manual_test", false, std::nullopt});
    ASSERT_TRUE(create_res.ok());
    EXPECT_TRUE(create_res.value().created);

    auto list_res = mgr.list_checkpoints();
    ASSERT_TRUE(list_res.ok());
    EXPECT_EQ(list_res.value().size(), 1U);

    // Mutate live state, then restore
    book_adapter.set_snapshot(BookSnapshot{});
    state_provider.state_.simulation_timestamp_ns = 0;
    pos_provider.pos_.last_processed_ordinal = 0;

    auto restore_res = mgr.restore_checkpoint(create_res.value().info.checkpoint_id, ctx);
    ASSERT_TRUE(restore_res.ok());
    EXPECT_TRUE(restore_res.value().restored);
    EXPECT_EQ(book_adapter.current_snapshot(), book);
    EXPECT_EQ(state_provider.state_.simulation_timestamp_ns, 9000);
    EXPECT_EQ(pos_provider.pos_.last_processed_ordinal, 42U);

    // Failure policy check on missing checkpoint
    auto missing_restore = mgr.restore_checkpoint("does_not_exist", ctx);
    EXPECT_FALSE(missing_restore.ok());
    EXPECT_TRUE(mgr.should_pause_replay());
    EXPECT_FALSE(mgr.failure_log().empty());

    std::filesystem::remove_all(root);
}

} // namespace
} // namespace lob::replay::checkpointing
