#include <gtest/gtest.h>

#include <string>

#include "replay/window/replay_window_config.hpp"
#include "replay/window/replay_window_diagnostics.hpp"
#include "replay/window/replay_window_validator.hpp"

using lob::ingestion::event_normalization::CanonicalEventType;
using namespace lob::replay::window;

TEST(ReplayWindowConfigTest, ParsesIso8601AndEpochNs) {
    auto utc_res = ReplayWindowConfigLoader::parse_iso8601_ns("1970-01-01T00:00:01.000000005Z");
    ASSERT_TRUE(utc_res.ok());
    EXPECT_EQ(utc_res.value(), 1000000005LL);

    auto offset_res = ReplayWindowConfigLoader::parse_iso8601_ns("1970-01-01T01:00:00+01:00");
    ASSERT_TRUE(offset_res.ok());
    EXPECT_EQ(offset_res.value(), 0LL);

    const std::string json_text = R"({
        "config_version": "1.0.0",
        "timestamp_field": "Receive",
        "replay_start": 1000,
        "replay_end": 2000,
        "inclusive_start": true,
        "inclusive_end": false,
        "instrument_filter_mode": "Include",
        "instrument_ids": ["AAPL", "MSFT"],
        "event_type_filter_mode": "Include",
        "event_types": ["AddOrder", "Trade"],
        "interval_mode": "FixedDuration",
        "interval_duration_value": 5,
        "interval_duration_unit": "Minutes"
    })";

    auto cfg_res = ReplayWindowConfigLoader::load_from_json_string(json_text);
    ASSERT_TRUE(cfg_res.ok());
    const auto& cfg = cfg_res.value();
    EXPECT_EQ(cfg.timestamp_field, TimestampField::Receive);
    EXPECT_EQ(cfg.replay_start_ns, 1000);
    EXPECT_EQ(cfg.replay_end_ns, 2000);
    EXPECT_TRUE(cfg.inclusive_start);
    EXPECT_FALSE(cfg.inclusive_end);
    EXPECT_EQ(cfg.interval_mode, IntervalMode::FixedDuration);
    EXPECT_EQ(cfg.interval_duration_value, 5u);
    EXPECT_EQ(cfg.interval_duration_unit, DurationUnit::Minutes);
    EXPECT_FALSE(cfg.configuration_fingerprint.empty());
}

TEST(ReplayWindowConfigTest, FingerprintIsDeterministicAcrossSetOrder) {
    const std::string json_a = R"({
        "instrument_filter_mode": "Include",
        "instrument_ids": ["MSFT", "AAPL"],
        "source_filter_mode": "Include",
        "source_ids": ["ITCH", "OUCH"],
        "event_type_filter_mode": "Include",
        "event_types": ["Trade", "AddOrder"]
    })";

    const std::string json_b = R"({
        "instrument_filter_mode": "Include",
        "instrument_ids": ["AAPL", "MSFT"],
        "source_filter_mode": "Include",
        "source_ids": ["OUCH", "ITCH"],
        "event_type_filter_mode": "Include",
        "event_types": ["AddOrder", "Trade"]
    })";

    auto a = ReplayWindowConfigLoader::load_from_json_string(json_a);
    auto b = ReplayWindowConfigLoader::load_from_json_string(json_b);
    ASSERT_TRUE(a.ok());
    ASSERT_TRUE(b.ok());
    EXPECT_EQ(a.value().configuration_fingerprint, b.value().configuration_fingerprint);
}

TEST(ReplayWindowValidatorTest, RejectsInvalidReplayBounds) {
    ReplayWindowConfiguration cfg;
    cfg.replay_start_ns = -1;
    ReplayWindowDiagnosticsCollector diag;
    auto res = ReplayWindowValidator::validate(cfg, &diag);
    ASSERT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "INVALID_REPLAY_START");
    EXPECT_EQ(diag.error_count(), 1u);

    cfg = ReplayWindowConfiguration{};
    cfg.replay_end_ns = -5;
    res = ReplayWindowValidator::validate(cfg);
    ASSERT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "INVALID_REPLAY_END");

    cfg = ReplayWindowConfiguration{};
    cfg.replay_start_ns = 200;
    cfg.replay_end_ns = 100;
    res = ReplayWindowValidator::validate(cfg);
    ASSERT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "START_AFTER_END");
}

TEST(ReplayWindowValidatorTest, RejectsEmptyIncludeLists) {
    ReplayWindowConfiguration cfg;
    cfg.instrument_filter_mode = FilterMode::Include;
    auto res = ReplayWindowValidator::validate(cfg);
    ASSERT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "EMPTY_INCLUDE_LIST");

    cfg = ReplayWindowConfiguration{};
    cfg.source_filter_mode = FilterMode::Include;
    res = ReplayWindowValidator::validate(cfg);
    ASSERT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "EMPTY_INCLUDE_LIST");

    cfg = ReplayWindowConfiguration{};
    cfg.event_type_filter_mode = FilterMode::Include;
    res = ReplayWindowValidator::validate(cfg);
    ASSERT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "EMPTY_INCLUDE_LIST");
}

TEST(ReplayWindowValidatorTest, RejectsUnknownCanonicalEventType) {
    ReplayWindowConfiguration cfg;
    cfg.event_type_filter_mode = FilterMode::Include;
    cfg.event_types = {CanonicalEventType::AddOrder, CanonicalEventType::Unknown};
    auto res = ReplayWindowValidator::validate(cfg);
    ASSERT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "INVALID_CANONICAL_EVENT_TYPE");
}

TEST(ReplayWindowValidatorTest, RejectsInvalidFixedDuration) {
    ReplayWindowConfiguration cfg;
    cfg.interval_mode = IntervalMode::FixedDuration;
    cfg.interval_duration_value = 0;
    auto res = ReplayWindowValidator::validate(cfg);
    ASSERT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "INVALID_INTERVAL_DURATION");
}

TEST(ReplayWindowValidatorTest, ValidatesCustomWindows) {
    ReplayWindowConfiguration cfg;
    cfg.interval_mode = IntervalMode::CustomWindows;

    // Empty custom windows
    auto res = ReplayWindowValidator::validate(cfg);
    ASSERT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "EMPTY_REPLAY_WINDOW");

    // Duplicate custom windows
    cfg.custom_windows = {
        TimeWindow{100, 200, true, true, "w1"},
        TimeWindow{100, 200, true, true, "w2"}
    };
    res = ReplayWindowValidator::validate(cfg);
    ASSERT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "DUPLICATE_CUSTOM_WINDOW");

    // Overlapping custom windows
    cfg.custom_windows = {
        TimeWindow{100, 200, true, true, "w1"},
        TimeWindow{200, 300, true, true, "w2"}
    };
    res = ReplayWindowValidator::validate(cfg);
    ASSERT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "OVERLAPPING_CUSTOM_WINDOWS");

    // Disjoint custom windows (half-open at 200)
    cfg.custom_windows = {
        TimeWindow{100, 200, true, false, "w1"},
        TimeWindow{200, 300, true, true, "w2"}
    };
    res = ReplayWindowValidator::validate(cfg);
    EXPECT_TRUE(res.ok());
}
