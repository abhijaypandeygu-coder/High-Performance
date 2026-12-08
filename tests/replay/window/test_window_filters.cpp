#include <gtest/gtest.h>

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/window/event_type_filter.hpp"
#include "replay/window/instrument_filter.hpp"
#include "replay/window/replay_window_config.hpp"
#include "replay/window/replay_window_diagnostics.hpp"
#include "replay/window/replay_window_result.hpp"
#include "replay/window/timestamp_range_filter.hpp"

namespace lob::replay::window {
namespace {

using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::event_normalization::NormalizedMarketEvent;

NormalizedMarketEvent make_event(
    const std::string& id,
    const std::string& instrument_id,
    CanonicalEventType event_type,
    std::optional<std::int64_t> exchange_ns,
    std::optional<std::int64_t> receive_ns = std::nullopt,
    std::optional<std::int64_t> ingestion_ns = std::nullopt,
    bool exchange_valid = true) {
    NormalizedMarketEvent ev;
    ev.event_id = id;
    ev.instrument_id = instrument_id;
    ev.event_type = event_type;
    ev.source.source_id = "SRC1";
    if (exchange_ns.has_value()) {
        ev.timestamps.exchange_timestamp.epoch_nanoseconds = exchange_ns;
        ev.timestamps.exchange_timestamp.valid = exchange_valid;
    }
    if (receive_ns.has_value()) {
        ev.timestamps.receive_timestamp.epoch_nanoseconds = receive_ns;
        ev.timestamps.receive_timestamp.valid = true;
    }
    if (ingestion_ns.has_value()) {
        ev.timestamps.ingestion_timestamp.epoch_nanoseconds = ingestion_ns;
        ev.timestamps.ingestion_timestamp.valid = true;
    }
    return ev;
}

TEST(TimestampRangeFilterTest, InclusiveAndExclusiveBoundaries) {
    TimestampRangeFilter inclusive_filter(
        TimestampField::Exchange, 1000, 2000, true, true, MissingTimestampPolicy::ExcludeAndReport);

    EXPECT_EQ(inclusive_filter.evaluate(make_event("e1", "AAPL", CanonicalEventType::AddOrder, 999), 0).decision,
              TimestampFilterDecision::Exclude);
    EXPECT_EQ(inclusive_filter.evaluate(make_event("e2", "AAPL", CanonicalEventType::AddOrder, 1000), 1).decision,
              TimestampFilterDecision::Include);
    EXPECT_EQ(inclusive_filter.evaluate(make_event("e3", "AAPL", CanonicalEventType::AddOrder, 1500), 2).decision,
              TimestampFilterDecision::Include);
    EXPECT_EQ(inclusive_filter.evaluate(make_event("e4", "AAPL", CanonicalEventType::AddOrder, 2000), 3).decision,
              TimestampFilterDecision::Include);
    EXPECT_EQ(inclusive_filter.evaluate(make_event("e5", "AAPL", CanonicalEventType::AddOrder, 2001), 4).decision,
              TimestampFilterDecision::Exclude);

    TimestampRangeFilter exclusive_filter(
        TimestampField::Exchange, 1000, 2000, false, false, MissingTimestampPolicy::ExcludeAndReport);

    EXPECT_EQ(exclusive_filter.evaluate(make_event("e2", "AAPL", CanonicalEventType::AddOrder, 1000), 1).decision,
              TimestampFilterDecision::Exclude);
    EXPECT_EQ(exclusive_filter.evaluate(make_event("e3", "AAPL", CanonicalEventType::AddOrder, 1500), 2).decision,
              TimestampFilterDecision::Include);
    EXPECT_EQ(exclusive_filter.evaluate(make_event("e4", "AAPL", CanonicalEventType::AddOrder, 2000), 3).decision,
              TimestampFilterDecision::Exclude);
}

TEST(TimestampRangeFilterTest, TimestampFieldSelection) {
    auto ev = make_event("e1", "AAPL", CanonicalEventType::Trade, 100, 500, 900);

    TimestampRangeFilter rx_filter(
        TimestampField::Receive, 400, 600, true, true, MissingTimestampPolicy::ExcludeAndReport);
    auto rx_eval = rx_filter.evaluate(ev, 0);
    EXPECT_EQ(rx_eval.decision, TimestampFilterDecision::Include);
    EXPECT_EQ(rx_eval.timestamp_ns, 500);

    TimestampRangeFilter ing_filter(
        TimestampField::Ingestion, 800, 1000, true, true, MissingTimestampPolicy::ExcludeAndReport);
    auto ing_eval = ing_filter.evaluate(ev, 0);
    EXPECT_EQ(ing_eval.decision, TimestampFilterDecision::Include);
    EXPECT_EQ(ing_eval.timestamp_ns, 900);
}

TEST(TimestampRangeFilterTest, MissingAndInvalidTimestampsWithoutFabrication) {
    auto missing_ev = make_event("e_miss", "AAPL", CanonicalEventType::AddOrder, std::nullopt);
    auto invalid_ev = make_event("e_inv", "AAPL", CanonicalEventType::AddOrder, 1500, std::nullopt, std::nullopt, false);

    ReplayWindowDiagnosticsCollector diag_exclude;
    TimestampRangeFilter exclude_filter(
        TimestampField::Exchange, 1000, 2000, true, true, MissingTimestampPolicy::ExcludeAndReport);
    auto eval_miss = exclude_filter.evaluate(missing_ev, 0, &diag_exclude);
    EXPECT_EQ(eval_miss.decision, TimestampFilterDecision::Exclude);
    EXPECT_TRUE(eval_miss.missing_or_invalid_timestamp);
    EXPECT_FALSE(eval_miss.timestamp_ns.has_value());
    EXPECT_EQ(diag_exclude.warning_count(), 1u);

    auto eval_inv = exclude_filter.evaluate(invalid_ev, 1, &diag_exclude);
    EXPECT_EQ(eval_inv.decision, TimestampFilterDecision::Exclude);
    EXPECT_TRUE(eval_inv.missing_or_invalid_timestamp);
    EXPECT_FALSE(eval_inv.timestamp_ns.has_value());
    EXPECT_EQ(diag_exclude.warning_count(), 2u);

    TimestampRangeFilter unresolved_filter(
        TimestampField::Exchange, 1000, 2000, true, true, MissingTimestampPolicy::Unresolved);
    EXPECT_EQ(unresolved_filter.evaluate(missing_ev, 0).decision, TimestampFilterDecision::Unresolved);

    ReplayWindowDiagnosticsCollector diag_fail;
    TimestampRangeFilter fail_filter(
        TimestampField::Exchange, 1000, 2000, true, true, MissingTimestampPolicy::FailSelection);
    EXPECT_EQ(fail_filter.evaluate(missing_ev, 0, &diag_fail).decision, TimestampFilterDecision::Fail);
    EXPECT_EQ(diag_fail.error_count(), 1u);
}

TEST(InstrumentFilterTest, AllIncludeExcludeEmptyAndUnknown) {
    auto aapl = make_event("e1", "AAPL", CanonicalEventType::AddOrder, 1000);
    auto msft = make_event("e2", "MSFT", CanonicalEventType::AddOrder, 1000);
    auto unknown = make_event("e3", "", CanonicalEventType::AddOrder, 1000);

    InstrumentFilter all_filter(FilterMode::All, {}, UnknownIdentifierPolicy::ExcludeAndReport);
    EXPECT_EQ(all_filter.evaluate(aapl, 0), InstrumentFilterDecision::Include);
    EXPECT_EQ(all_filter.evaluate(msft, 1), InstrumentFilterDecision::Include);
    EXPECT_EQ(all_filter.evaluate(unknown, 2), InstrumentFilterDecision::Exclude);

    InstrumentFilter empty_include(FilterMode::Include, {}, UnknownIdentifierPolicy::Ignore);
    EXPECT_EQ(empty_include.evaluate(aapl, 0), InstrumentFilterDecision::Exclude);

    InstrumentFilter include_filter(FilterMode::Include, {"AAPL"}, UnknownIdentifierPolicy::ExcludeAndReport);
    EXPECT_EQ(include_filter.evaluate(aapl, 0), InstrumentFilterDecision::Include);
    EXPECT_EQ(include_filter.evaluate(msft, 1), InstrumentFilterDecision::Exclude);

    InstrumentFilter exclude_filter(FilterMode::Exclude, {"AAPL"}, UnknownIdentifierPolicy::ExcludeAndReport);
    EXPECT_EQ(exclude_filter.evaluate(aapl, 0), InstrumentFilterDecision::Exclude);
    EXPECT_EQ(exclude_filter.evaluate(msft, 1), InstrumentFilterDecision::Include);

    ReplayWindowDiagnosticsCollector diag;
    InstrumentFilter reject_unknown(FilterMode::All, {}, UnknownIdentifierPolicy::RejectConfiguration);
    EXPECT_EQ(reject_unknown.evaluate(unknown, 0, &diag), InstrumentFilterDecision::Fail);
    EXPECT_EQ(diag.error_count(), 1u);
}

TEST(EventTypeFilterTest, AllIncludeExcludeAndUnknown) {
    auto add_ev = make_event("e1", "AAPL", CanonicalEventType::AddOrder, 1000);
    auto trade_ev = make_event("e2", "AAPL", CanonicalEventType::Trade, 1000);
    auto unknown_ev = make_event("e3", "AAPL", CanonicalEventType::Unknown, 1000);

    EventTypeFilter all_filter(FilterMode::All, {}, UnknownIdentifierPolicy::ExcludeAndReport);
    EXPECT_EQ(all_filter.evaluate(add_ev, 0), EventTypeFilterDecision::Include);
    EXPECT_EQ(all_filter.evaluate(trade_ev, 1), EventTypeFilterDecision::Include);
    EXPECT_EQ(all_filter.evaluate(unknown_ev, 2), EventTypeFilterDecision::Exclude);

    EventTypeFilter include_filter(
        FilterMode::Include, {CanonicalEventType::Trade}, UnknownIdentifierPolicy::ExcludeAndReport);
    EXPECT_EQ(include_filter.evaluate(add_ev, 0), EventTypeFilterDecision::Exclude);
    EXPECT_EQ(include_filter.evaluate(trade_ev, 1), EventTypeFilterDecision::Include);

    EventTypeFilter exclude_filter(
        FilterMode::Exclude, {CanonicalEventType::Trade}, UnknownIdentifierPolicy::ExcludeAndReport);
    EXPECT_EQ(exclude_filter.evaluate(add_ev, 0), EventTypeFilterDecision::Include);
    EXPECT_EQ(exclude_filter.evaluate(trade_ev, 1), EventTypeFilterDecision::Exclude);

    ReplayWindowDiagnosticsCollector diag;
    EventTypeFilter reject_unknown(FilterMode::All, {}, UnknownIdentifierPolicy::RejectConfiguration);
    EXPECT_EQ(reject_unknown.evaluate(unknown_ev, 0, &diag), EventTypeFilterDecision::Fail);
    EXPECT_EQ(diag.error_count(), 1u);
}

TEST(CombinedFiltersTest, SequentialEvaluation) {
    ReplayWindowConfiguration cfg;
    cfg.timestamp_field = TimestampField::Exchange;
    cfg.replay_start_ns = 1000;
    cfg.replay_end_ns = 2000;
    cfg.instrument_filter_mode = FilterMode::Include;
    cfg.instrument_ids = {"AAPL"};
    cfg.event_type_filter_mode = FilterMode::Include;
    cfg.event_types = {CanonicalEventType::Trade};

    TimestampRangeFilter ts_filter(cfg);
    InstrumentFilter inst_filter(cfg);
    EventTypeFilter type_filter(cfg);

    std::vector<NormalizedMarketEvent> events = {
        make_event("e1", "AAPL", CanonicalEventType::Trade, 1500),
        make_event("e2", "MSFT", CanonicalEventType::Trade, 1500),
        make_event("e3", "AAPL", CanonicalEventType::AddOrder, 1500),
        make_event("e4", "AAPL", CanonicalEventType::Trade, 2500),
    };

    std::vector<std::string> selected_ids;
    for (std::size_t i = 0; i < events.size(); ++i) {
        if (ts_filter.evaluate(events[i], i).decision != TimestampFilterDecision::Include) {
            continue;
        }
        if (inst_filter.evaluate(events[i], i) != InstrumentFilterDecision::Include) {
            continue;
        }
        if (type_filter.evaluate(events[i], i) != EventTypeFilterDecision::Include) {
            continue;
        }
        selected_ids.push_back(events[i].event_id);
    }

    ASSERT_EQ(selected_ids.size(), 1u);
    EXPECT_EQ(selected_ids[0], "e1");
}

} // namespace
} // namespace lob::replay::window
