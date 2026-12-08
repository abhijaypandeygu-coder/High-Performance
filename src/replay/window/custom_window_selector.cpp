#include "replay/window/custom_window_selector.hpp"

#include <unordered_set>

namespace lob::replay::window {

std::optional<std::int64_t> CustomWindowSelector::extract_timestamp(
    const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
    TimestampField field) noexcept {
    const lob::ingestion::timestamps::NormalizedTimestamp* ts = nullptr;
    switch (field) {
        case TimestampField::Exchange:
            ts = &event.timestamps.exchange_timestamp;
            break;
        case TimestampField::Receive:
            ts = &event.timestamps.receive_timestamp;
            break;
        case TimestampField::Ingestion:
            ts = &event.timestamps.ingestion_timestamp;
            break;
    }
    if (ts != nullptr && ts->valid && ts->epoch_nanoseconds.has_value()) {
        return ts->epoch_nanoseconds;
    }
    return std::nullopt;
}

bool CustomWindowSelector::matches_window(
    std::int64_t timestamp_ns,
    const TimeWindow& window) noexcept {
    const bool after_start = window.inclusive_start
        ? (timestamp_ns >= window.start_ns)
        : (timestamp_ns > window.start_ns);
    const bool before_end = window.inclusive_end
        ? (timestamp_ns <= window.end_ns)
        : (timestamp_ns < window.end_ns);
    return after_start && before_end;
}

CustomWindowSelectionResult CustomWindowSelector::select(
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
    const std::vector<std::size_t>& candidate_indices,
    const std::vector<TimeWindow>& windows,
    TimestampField timestamp_field,
    ReplayWindowDiagnosticsCollector* diagnostics) {
    CustomWindowSelectionResult result;

    if (windows.empty()) {
        result.selected_indices = candidate_indices;
        return result;
    }

    result.intervals.reserve(windows.size());
    for (std::size_t w = 0; w < windows.size(); ++w) {
        ReplayInterval interval;
        interval.index = static_cast<std::uint64_t>(w);
        interval.start_ns = windows[w].start_ns;
        interval.end_ns = windows[w].end_ns;
        interval.inclusive_start = windows[w].inclusive_start;
        interval.inclusive_end = windows[w].inclusive_end;
        interval.label = windows[w].label;
        result.intervals.push_back(std::move(interval));
    }

    std::unordered_set<std::size_t> seen_indices;
    seen_indices.reserve(candidate_indices.size());

    for (const std::size_t idx : candidate_indices) {
        if (idx >= events.size()) {
            continue;
        }
        const auto ts = extract_timestamp(events[idx], timestamp_field);
        if (!ts.has_value()) {
            ++result.excluded_out_of_window;
            continue;
        }

        bool matched_any = false;
        for (std::size_t w = 0; w < windows.size(); ++w) {
            if (matches_window(*ts, windows[w])) {
                ++result.intervals[w].event_count;
                result.intervals[w].event_indices.push_back(idx);

                if (!matched_any) {
                    matched_any = true;
                    if (seen_indices.insert(idx).second) {
                        result.selected_indices.push_back(idx);
                        result.event_to_window_index[idx] = static_cast<std::uint64_t>(w);
                    }
                } else {
                    ++result.deduplicated_matches;
                }
            }
        }

        if (!matched_any) {
            ++result.excluded_out_of_window;
            if (diagnostics != nullptr) {
                diagnostics->record(
                    ReplayWindowDiagnosticCode::OUT_OF_WINDOW_EVENT,
                    DiagnosticSeverity::Info,
                    "Event timestamp outside all custom replay windows",
                    static_cast<std::uint64_t>(idx),
                    events[idx].event_id,
                    events[idx].source.source_id,
                    events[idx].instrument_id,
                    to_string(timestamp_field));
            }
        }
    }

    if (diagnostics != nullptr) {
        for (const auto& interval : result.intervals) {
            if (interval.event_count == 0) {
                diagnostics->record(
                    ReplayWindowDiagnosticCode::EMPTY_REPLAY_WINDOW,
                    DiagnosticSeverity::Warning,
                    "Custom replay window matched zero events: " + interval.label);
            }
        }
    }

    return result;
}

} // namespace lob::replay::window
