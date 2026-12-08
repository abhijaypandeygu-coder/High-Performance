#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

#include "ingestion/data_quality/dataset_manifest.hpp"
#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/ordering/ordering_types.hpp"
#include "replay/window/bounded_event_selector.hpp"
#include "replay/window/custom_window_selector.hpp"
#include "replay/window/replay_interval_manager.hpp"
#include "replay/window/replay_window_config.hpp"
#include "replay/window/replay_window_diagnostics.hpp"

namespace lob::replay::window {
namespace {

lob::ingestion::event_normalization::NormalizedMarketEvent make_event(
    std::string id,
    std::string instrument_id,
    std::int64_t exchange_ts_ns) {
    lob::ingestion::event_normalization::NormalizedMarketEvent ev;
    ev.event_id = std::move(id);
    ev.source.source_id = "feed_a";
    ev.instrument_id = std::move(instrument_id);
    ev.timestamps.exchange_timestamp.valid = true;
    ev.timestamps.exchange_timestamp.epoch_nanoseconds = exchange_ts_ns;
    ev.timestamps.receive_timestamp.valid = true;
    ev.timestamps.receive_timestamp.epoch_nanoseconds = exchange_ts_ns + 10;
    ev.timestamps.ingestion_timestamp.valid = true;
    ev.timestamps.ingestion_timestamp.epoch_nanoseconds = exchange_ts_ns + 20;
    return ev;
}

TEST(CustomWindowSelectorTest, SingleAndMultipleWindowsWithBoundaries) {
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent> events = {
        make_event("e0", "AAPL", 100),
        make_event("e1", "AAPL", 150),
        make_event("e2", "AAPL", 200),
        make_event("e3", "AAPL", 250),
        make_event("e4", "AAPL", 300),
    };
    const std::vector<std::size_t> candidates = {0, 1, 2, 3, 4};

    const std::vector<TimeWindow> windows = {
        TimeWindow{100, 200, true, false, "w0"},   // [100, 200) -> 100, 150
        TimeWindow{250, 300, false, true, "w1"},   // (250, 300] -> 300
    };

    ReplayWindowDiagnosticsCollector diagnostics;
    const auto result = CustomWindowSelector::select(
        events, candidates, windows, TimestampField::Exchange, &diagnostics);

    EXPECT_EQ(result.selected_indices, (std::vector<std::size_t>{0, 1, 4}));
    ASSERT_EQ(result.intervals.size(), 2U);
    EXPECT_EQ(result.intervals[0].event_count, 2U);
    EXPECT_EQ(result.intervals[0].event_indices, (std::vector<std::size_t>{0, 1}));
    EXPECT_EQ(result.intervals[1].event_count, 1U);
    EXPECT_EQ(result.intervals[1].event_indices, (std::vector<std::size_t>{4}));
    EXPECT_EQ(result.excluded_out_of_window, 2U);
    EXPECT_EQ(result.deduplicated_matches, 0U);
}

TEST(CustomWindowSelectorTest, OverlappingAndAdjacentWindowsDeduplicateEvents) {
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent> events = {
        make_event("e0", "MSFT", 100),
        make_event("e1", "MSFT", 150),
        make_event("e2", "MSFT", 200),
        make_event("e3", "MSFT", 250),
    };
    const std::vector<std::size_t> candidates = {0, 1, 2, 3};

    // Overlapping at 150 and 200; adjacent at 200
    const std::vector<TimeWindow> windows = {
        TimeWindow{100, 200, true, true, "w0"},
        TimeWindow{150, 250, true, true, "w1"},
    };

    const auto result = CustomWindowSelector::select(
        events, candidates, windows, TimestampField::Exchange);

    EXPECT_EQ(result.selected_indices, (std::vector<std::size_t>{0, 1, 2, 3}));
    EXPECT_EQ(result.deduplicated_matches, 2U); // e1 and e2 match both windows
    EXPECT_EQ(result.intervals[0].event_count, 3U);
    EXPECT_EQ(result.intervals[1].event_count, 3U);
    EXPECT_EQ(result.event_to_window_index.at(0), 0U);
    EXPECT_EQ(result.event_to_window_index.at(1), 0U);
    EXPECT_EQ(result.event_to_window_index.at(3), 1U);
}

TEST(BoundedEventSelectorTest, StartOrdinalAndCaps) {
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent> events = {
        make_event("e0", "AAPL", 100),
        make_event("e1", "AAPL", 110),
        make_event("e2", "MSFT", 120),
        make_event("e3", "AAPL", 130),
        make_event("e4", "MSFT", 140),
        make_event("e5", "NVDA", 150),
    };
    const std::vector<std::size_t> candidates = {0, 1, 2, 3, 4, 5};

    lob::replay::ordering::OrderingResult ordering;
    for (std::size_t i = 0; i < events.size(); ++i) {
        lob::replay::ordering::OrderingDecision dec;
        dec.input_ordinal = i;
        dec.output_ordinal = 100 + i;
        ordering.decisions.push_back(dec);
    }

    const std::unordered_map<std::size_t, std::uint64_t> event_to_window = {
        {0, 0}, {1, 0}, {2, 0}, {3, 1}, {4, 1}, {5, 1}
    };

    BoundedSelectionConfig cfg;
    cfg.start_ordinal = 101;              // skips e0 (ordinal 100)
    cfg.max_events_per_instrument = 1;    // skips e3 (2nd AAPL) and e4 (2nd MSFT)
    cfg.max_events = 3;

    const auto result = BoundedEventSelector::select(
        events, candidates, cfg, &ordering, &event_to_window);

    EXPECT_EQ(result.selected_indices, (std::vector<std::size_t>{1, 2, 5}));
    EXPECT_EQ(result.excluded_by_start_ordinal, 1U);
    EXPECT_EQ(result.excluded_by_instrument_cap, 2U);
    EXPECT_EQ(result.excluded_by_global_cap, 0U);
}

TEST(BoundedEventSelectorTest, PerWindowAndGlobalCap) {
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent> events = {
        make_event("e0", "AAPL", 100),
        make_event("e1", "MSFT", 110),
        make_event("e2", "NVDA", 120),
        make_event("e3", "AMZN", 130),
    };
    const std::vector<std::size_t> candidates = {0, 1, 2, 3};
    const std::unordered_map<std::size_t, std::uint64_t> event_to_window = {
        {0, 0}, {1, 0}, {2, 1}, {3, 1}
    };

    BoundedSelectionConfig cfg;
    cfg.max_events_per_window = 1;
    cfg.max_events = 2;

    const auto result = BoundedEventSelector::select(
        events, candidates, cfg, nullptr, &event_to_window);

    EXPECT_EQ(result.selected_indices, (std::vector<std::size_t>{0, 2}));
    EXPECT_EQ(result.excluded_by_window_cap, 1U);
    EXPECT_EQ(result.excluded_by_global_cap, 1U);
}

TEST(ReplayIntervalManagerTest, DurationConversionAndAllFourModes) {
    EXPECT_EQ(ReplayIntervalManager::duration_to_ns(5, DurationUnit::Seconds), 5'000'000'000LL);
    EXPECT_EQ(ReplayIntervalManager::duration_to_ns(2, DurationUnit::Minutes), 120'000'000'000LL);
    EXPECT_EQ(ReplayIntervalManager::duration_to_ns(1, DurationUnit::Hours), 3'600'000'000'000LL);

    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent> events = {
        make_event("e0", "AAPL", 1'000'000'000LL),
        make_event("e1", "AAPL", 5'000'000'000LL),
    };

    // 1. ExplicitRange
    {
        ReplayWindowConfiguration cfg;
        cfg.interval_mode = IntervalMode::ExplicitRange;
        cfg.replay_start_ns = 1'500'000'000LL;
        cfg.replay_end_ns = 4'500'000'000LL;
        const auto intervals = ReplayIntervalManager::resolve_intervals(cfg, events);
        ASSERT_EQ(intervals.size(), 1U);
        EXPECT_EQ(intervals[0].start_ns, 1'500'000'000LL);
        EXPECT_EQ(intervals[0].end_ns, 4'500'000'000LL);
    }

    // 2. FixedDuration
    {
        ReplayWindowConfiguration cfg;
        cfg.interval_mode = IntervalMode::FixedDuration;
        cfg.replay_start_ns = 1'000'000'000LL;
        cfg.interval_duration_value = 2;
        cfg.interval_duration_unit = DurationUnit::Seconds;
        const auto intervals = ReplayIntervalManager::resolve_intervals(cfg, events);
        ASSERT_EQ(intervals.size(), 1U);
        EXPECT_EQ(intervals[0].start_ns, 1'000'000'000LL);
        EXPECT_EQ(intervals[0].end_ns, 3'000'000'000LL);
    }

    // 3. CustomWindows
    {
        ReplayWindowConfiguration cfg;
        cfg.interval_mode = IntervalMode::CustomWindows;
        cfg.custom_windows = {
            TimeWindow{100, 200, true, true, "open"},
            TimeWindow{300, 400, true, false, "close"},
        };
        const auto intervals = ReplayIntervalManager::resolve_intervals(cfg, events);
        ASSERT_EQ(intervals.size(), 2U);
        EXPECT_EQ(intervals[0].label, "open");
        EXPECT_EQ(intervals[1].label, "close");
    }

    // 4. DatasetRange (from manifest)
    {
        ReplayWindowConfiguration cfg;
        cfg.interval_mode = IntervalMode::DatasetRange;
        lob::ingestion::data_quality::DatasetManifest manifest;
        manifest.coverage.observed_exchange_range.start_ns = 900'000'000LL;
        manifest.coverage.observed_exchange_range.end_ns = 6'000'000'000LL;
        const auto intervals = ReplayIntervalManager::resolve_intervals(cfg, events, &manifest);
        ASSERT_EQ(intervals.size(), 1U);
        EXPECT_EQ(intervals[0].start_ns, 900'000'000LL);
        EXPECT_EQ(intervals[0].end_ns, 6'000'000'000LL);
    }
}

} // namespace
} // namespace lob::replay::window
