#include "replay/checkpointing/checkpoint_config.hpp"
#include "replay/checkpointing/checkpoint_interfaces.hpp"
#include "replay/checkpointing/checkpoint_metadata.hpp"
#include "replay/checkpointing/checkpoint_state.hpp"
#include "replay/checkpointing/checkpoint_types.hpp"

#include <gtest/gtest.h>

#include <string>

namespace lob::replay::checkpointing {
namespace {

TEST(CheckpointModelTest, EnumToStringHelpers) {
    EXPECT_EQ(to_string(CheckpointIntervalMode::EventCount), "EventCount");
    EXPECT_EQ(to_string(CheckpointIntervalMode::SimulationTime), "SimulationTime");
    EXPECT_EQ(to_string(CheckpointIntervalMode::Manual), "Manual");

    EXPECT_EQ(to_string(CheckpointFailurePolicy::ContinueAndLog), "ContinueAndLog");
    EXPECT_EQ(to_string(CheckpointFailurePolicy::PauseAndReport), "PauseAndReport");
    EXPECT_EQ(to_string(CheckpointFailurePolicy::StopReplay), "StopReplay");

    EXPECT_EQ(to_string(CheckpointValidationStatus::Valid), "Valid");
    EXPECT_EQ(to_string(CheckpointValidationStatus::ValidWithWarnings), "ValidWithWarnings");
    EXPECT_EQ(to_string(CheckpointValidationStatus::Invalid), "Invalid");
    EXPECT_EQ(to_string(CheckpointValidationStatus::Incompatible), "Incompatible");
    EXPECT_EQ(to_string(CheckpointValidationStatus::Incomplete), "Incomplete");
    EXPECT_EQ(to_string(CheckpointValidationStatus::UnsupportedVersion), "UnsupportedVersion");

    EXPECT_EQ(to_string(CheckpointCompletionStatus::InProgress), "InProgress");
    EXPECT_EQ(to_string(CheckpointCompletionStatus::Complete), "Complete");
    EXPECT_EQ(to_string(CheckpointCompletionStatus::Failed), "Failed");
}

TEST(CheckpointModelTest, InMemoryBookAdapterCaptureAndRestore) {
    BookSnapshot initial;
    initial.schema_version = 1;
    InstrumentBookSnapshot inst;
    inst.instrument_id = "AAPL";
    inst.book_version = 42;
    inst.bids.push_back(PriceLevelSnapshot{
        15000,
        {BookOrderSnapshot{101, 0, 15000, 100, 1}}
    });
    initial.instruments.push_back(inst);

    InMemoryBookAdapter adapter;
    auto restore_res = adapter.restore_book_snapshot(initial);
    ASSERT_TRUE(restore_res.ok());
    EXPECT_TRUE(restore_res.value());

    auto capture_res = adapter.capture_book_snapshot();
    ASSERT_TRUE(capture_res.ok());
    EXPECT_EQ(capture_res.value(), initial);
}

TEST(CheckpointConfigTest, LoadValidJsonAndDeterministicFingerprint) {
    const std::string json_text = R"({
        "enabled": true,
        "checkpoint_dir": "checkpoints/run1",
        "interval_mode": "SimulationTime",
        "event_interval": 5000,
        "simulation_time_interval_ns": 250000000,
        "max_retained_checkpoints": 5,
        "verify_on_write": true,
        "verify_on_restore": false,
        "strict_compatibility": true,
        "failure_policy": "StopReplay"
    })";

    auto res1 = CheckpointConfigLoader::load_from_json_string(json_text);
    ASSERT_TRUE(res1.ok());
    EXPECT_TRUE(res1.value().enabled);
    EXPECT_EQ(res1.value().checkpoint_dir, "checkpoints/run1");
    EXPECT_EQ(res1.value().interval_mode, CheckpointIntervalMode::SimulationTime);
    EXPECT_EQ(res1.value().event_interval, 5000U);
    EXPECT_EQ(res1.value().simulation_time_interval_ns, 250000000U);
    EXPECT_EQ(res1.value().max_retained_checkpoints, 5U);
    EXPECT_TRUE(res1.value().verify_on_write);
    EXPECT_FALSE(res1.value().verify_on_restore);
    EXPECT_TRUE(res1.value().strict_compatibility);
    EXPECT_EQ(res1.value().failure_policy, CheckpointFailurePolicy::StopReplay);
    EXPECT_FALSE(res1.value().fingerprint_sha256.empty());

    auto res2 = CheckpointConfigLoader::load_from_json_string(json_text);
    ASSERT_TRUE(res2.ok());
    EXPECT_EQ(res1.value().fingerprint_sha256, res2.value().fingerprint_sha256);
}

TEST(CheckpointConfigTest, RejectsNonPositiveIntervals) {
    const std::string zero_event = R"({"event_interval": 0})";
    EXPECT_FALSE(CheckpointConfigLoader::load_from_json_string(zero_event).ok());

    const std::string neg_event = R"({"event_interval": -10})";
    EXPECT_FALSE(CheckpointConfigLoader::load_from_json_string(neg_event).ok());

    const std::string zero_sim = R"({"simulation_time_interval_ns": 0})";
    EXPECT_FALSE(CheckpointConfigLoader::load_from_json_string(zero_sim).ok());

    const std::string neg_sim = R"({"simulation_time_interval_ns": -1})";
    EXPECT_FALSE(CheckpointConfigLoader::load_from_json_string(neg_sim).ok());
}

TEST(CheckpointConfigTest, RejectsEmptyDirWhenEnabledAndInvalidEnums) {
    const std::string empty_dir = R"({"enabled": true, "checkpoint_dir": ""})";
    EXPECT_FALSE(CheckpointConfigLoader::load_from_json_string(empty_dir).ok());

    const std::string bad_mode = R"({"interval_mode": "InvalidMode"})";
    EXPECT_FALSE(CheckpointConfigLoader::load_from_json_string(bad_mode).ok());

    const std::string bad_policy = R"({"failure_policy": "IgnoreEverything"})";
    EXPECT_FALSE(CheckpointConfigLoader::load_from_json_string(bad_policy).ok());

    const std::string bad_json = R"({not valid json)";
    EXPECT_FALSE(CheckpointConfigLoader::load_from_json_string(bad_json).ok());
}

TEST(CheckpointConfigTest, MissingFileReturnsError) {
    auto res = CheckpointConfigLoader::load_from_file("nonexistent_checkpoint_config.json");
    EXPECT_FALSE(res.ok());
}

} // namespace
} // namespace lob::replay::checkpointing
