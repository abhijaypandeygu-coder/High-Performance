#include <cstdint>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/clock/replay_clock.hpp"
#include "replay/ordering/ordering_engine.hpp"
#include "replay/window/replay_window_controller.hpp"

namespace lob::replay::window::test {
namespace {

using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::event_normalization::NormalizedMarketEvent;
using lob::replay::clock::ReplayClock;
using lob::replay::ordering::OrderingEngine;

NormalizedMarketEvent make_event(
    std::string id,
    std::string instrument,
    CanonicalEventType type,
    std::int64_t ts_ns,
    std::uint64_t seq) {
    NormalizedMarketEvent ev;
    ev.event_id = std::move(id);
    ev.source.source_id = "ITCH";
    ev.instrument_id = std::move(instrument);
    ev.event_type = type;
    ev.timestamps.exchange_timestamp.epoch_nanoseconds = ts_ns;
    ev.timestamps.exchange_timestamp.valid = true;
    ev.timestamps.receive_timestamp.epoch_nanoseconds = ts_ns + 100;
    ev.timestamps.receive_timestamp.valid = true;
    ev.timestamps.ingestion_timestamp.epoch_nanoseconds = ts_ns + 200;
    ev.timestamps.ingestion_timestamp.valid = true;
    ev.sequence.sequence_number = seq;
    return ev;
}

TEST(ReplayWindowIntegrationTest, OrderingToWindowToReplayClockPipeline) {
    std::vector<NormalizedMarketEvent> raw_events = {
        make_event("e1", "AAPL", CanonicalEventType::AddOrder, 1000, 1),
        make_event("e2", "AAPL", CanonicalEventType::CancelOrder, 2000, 2),
        make_event("e3", "GOOG", CanonicalEventType::AddOrder, 3000, 3),
        make_event("e4", "AAPL", CanonicalEventType::Trade, 4000, 4),
        make_event("e5", "MSFT", CanonicalEventType::Trade, 5000, 5),
        make_event("e6", "MSFT", CanonicalEventType::AddOrder, 6000, 6),
    };

    lob::replay::ordering::OrderingConfiguration ord_cfg;
    ord_cfg.mode = lob::replay::ordering::OrderingMode::TimestampFirst;
    ord_cfg.source_priorities["ITCH"] = 1;
    OrderingEngine ordering_engine(ord_cfg);
    auto ord_res = ordering_engine.order(raw_events);
    ASSERT_TRUE(ord_res.ok) << (ord_res.diagnostics.empty() ? "" : ord_res.diagnostics[0].message);
    ASSERT_EQ(ord_res.ordered_events.size(), 6U)
        << (ord_res.diagnostics.empty() ? "" : ord_res.diagnostics[0].message);

    ReplayWindowConfiguration win_cfg;
    win_cfg.timestamp_field = TimestampField::Exchange;
    win_cfg.replay_start_ns = 1000;
    win_cfg.replay_end_ns = 5500;
    win_cfg.instrument_filter_mode = FilterMode::Include;
    win_cfg.instrument_ids = {"AAPL", "MSFT"};
    win_cfg.event_type_filter_mode = FilterMode::Include;
    win_cfg.event_types = {CanonicalEventType::AddOrder, CanonicalEventType::Trade};
    win_cfg.interval_mode = IntervalMode::ExplicitRange;

    BoundedSelectionConfig bounds;
    bounds.max_events = 3;

    ReplayWindowController controller;
    auto win_res = controller.apply(ord_res, win_cfg, bounds);

    ASSERT_TRUE(win_res.ok);
    // Candidates passing timestamp [1000,5500], instrument {AAPL,MSFT}, type {Add,Trade}:
    // e1 (1000, AAPL, Add), e4 (4000, AAPL, Trade), e5 (5000, MSFT, Trade)
    ASSERT_EQ(win_res.selected_events_count, 3U);
    ASSERT_EQ(win_res.filtered_ordering_result.ordered_events.size(), 3U);
    EXPECT_EQ(win_res.filtered_ordering_result.ordered_events[0].event_id, "e1");
    EXPECT_EQ(win_res.filtered_ordering_result.ordered_events[1].event_id, "e4");
    EXPECT_EQ(win_res.filtered_ordering_result.ordered_events[2].event_id, "e5");

    lob::replay::clock::ReplayClockConfiguration clk_cfg;
    ReplayClock clock(win_res.filtered_ordering_result, clk_cfg);
    ASSERT_TRUE(clock.start().ok());

    std::vector<std::string> dispatched_ids;
    while (clock.next_ordinal() < clock.total_events()) {
        const auto cur_ord = clock.next_ordinal();
        auto adv = clock.advance_if_eligible();
        ASSERT_TRUE(adv.ok());
        if (adv.value().eligible) {
            dispatched_ids.push_back(
                win_res.filtered_ordering_result.ordered_events[cur_ord].event_id);
        } else {
            break;
        }
    }
    ASSERT_EQ(dispatched_ids.size(), 3U);
    EXPECT_EQ(dispatched_ids[0], "e1");
    EXPECT_EQ(dispatched_ids[1], "e4");
    EXPECT_EQ(dispatched_ids[2], "e5");
}

TEST(ReplayWindowIntegrationTest, DeterministicSelectionAcrossRuns) {
    std::vector<NormalizedMarketEvent> events;
    events.reserve(100);
    for (int i = 0; i < 100; ++i) {
        events.push_back(make_event(
            "ev-" + std::to_string(i),
            (i % 2 == 0) ? "AAPL" : "MSFT",
            (i % 3 == 0) ? CanonicalEventType::Trade : CanonicalEventType::AddOrder,
            10000 + i * 100,
            static_cast<std::uint64_t>(i + 1)));
    }

    ReplayWindowConfiguration cfg;
    cfg.timestamp_field = TimestampField::Exchange;
    cfg.replay_start_ns = 11000;
    cfg.replay_end_ns = 18000;
    cfg.instrument_filter_mode = FilterMode::Include;
    cfg.instrument_ids = {"AAPL"};
    cfg.interval_mode = IntervalMode::ExplicitRange;

    BoundedSelectionConfig bounds;
    bounds.start_ordinal = 5;
    bounds.max_events = 20;

    ReplayWindowController controller;
    auto res1 = controller.apply(events, cfg, bounds);
    auto res2 = controller.apply(events, cfg, bounds);

    ASSERT_TRUE(res1.ok);
    ASSERT_TRUE(res2.ok);
    EXPECT_EQ(res1.selected_indices, res2.selected_indices);
    EXPECT_EQ(res1.configuration_fingerprint, res2.configuration_fingerprint);
    EXPECT_EQ(res1.selected_events_count, res2.selected_events_count);
    EXPECT_EQ(res1.excluded_events_count, res2.excluded_events_count);
}

} // namespace
} // namespace lob::replay::window::test
