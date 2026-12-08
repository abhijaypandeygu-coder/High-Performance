#include "replay/window/replay_window_controller.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <optional>
#include <unordered_map>
#include <vector>

#include "replay/window/custom_window_selector.hpp"
#include "replay/window/event_type_filter.hpp"
#include "replay/window/instrument_filter.hpp"
#include "replay/window/replay_interval_manager.hpp"
#include "replay/window/replay_window_diagnostics.hpp"
#include "replay/window/replay_window_validator.hpp"
#include "replay/window/timestamp_range_filter.hpp"

namespace lob::replay::window {

ReplayWindowResult ReplayWindowController::apply(
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
    const ReplayWindowConfiguration& config,
    const BoundedSelectionConfig& bounds,
    const lob::ingestion::data_quality::DatasetManifest* manifest) const {
    return apply_impl(events, nullptr, config, bounds, manifest);
}

ReplayWindowResult ReplayWindowController::apply(
    const lob::replay::ordering::OrderingResult& ordering_result,
    const ReplayWindowConfiguration& config,
    const BoundedSelectionConfig& bounds,
    const lob::ingestion::data_quality::DatasetManifest* manifest) const {
    return apply_impl(ordering_result.ordered_events, &ordering_result, config, bounds, manifest);
}

ReplayWindowResult ReplayWindowController::apply_impl(
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
    const lob::replay::ordering::OrderingResult* ordering_result,
    const ReplayWindowConfiguration& config,
    const BoundedSelectionConfig& bounds,
    const lob::ingestion::data_quality::DatasetManifest* manifest) const {
    ReplayWindowResult result;
    result.total_input_events = events.size();
    result.configuration_fingerprint = config.configuration_fingerprint.empty()
        ? ReplayWindowConfigLoader::compute_fingerprint(config)
        : config.configuration_fingerprint;

    ReplayWindowDiagnosticsCollector diagnostics;

    auto finalize_summary = [&](bool ok_flag) {
        result.ok = ok_flag;
        result.diagnostics = diagnostics.diagnostics();
        result.summary.total_input_events = result.total_input_events;
        result.summary.selected_events = result.selected_events_count;
        result.summary.excluded_events = result.excluded_events_count;
        result.summary.unresolved_events = result.unresolved_events_count;
        result.summary.interval_count = result.intervals.size();
        result.summary.configuration_fingerprint = result.configuration_fingerprint;
        diagnostics.populate_summary(result.summary);
    };

    // 1. Validate configuration
    auto val_res = ReplayWindowValidator::validate(config, &diagnostics);
    if (!val_res.ok()) {
        finalize_summary(false);
        return result;
    }

    // Initial candidate indices preserving M02.01 input order
    std::vector<std::size_t> candidates(events.size());
    std::iota(candidates.begin(), candidates.end(), 0);

    // 2. TimestampRangeFilter
    TimestampRangeFilter ts_filter(config);
    std::vector<std::size_t> ts_passed;
    ts_passed.reserve(candidates.size());
    std::vector<std::optional<std::int64_t>> extracted_ts(events.size());

    for (std::size_t idx : candidates) {
        auto eval = ts_filter.evaluate(events[idx], idx, &diagnostics);
        extracted_ts[idx] = eval.timestamp_ns;
        if (eval.decision == TimestampFilterDecision::Fail) {
            finalize_summary(false);
            return result;
        }
        if (eval.decision == TimestampFilterDecision::Unresolved) {
            ++result.unresolved_events_count;
            continue;
        }
        if (eval.decision == TimestampFilterDecision::Exclude) {
            ++result.excluded_events_count;
            continue;
        }
        ts_passed.push_back(idx);
    }

    // 3. CustomWindowSelector (if CustomWindows mode or custom_windows provided)
    std::vector<std::size_t> window_passed;
    std::unordered_map<std::size_t, std::uint64_t> event_to_window;
    if (config.interval_mode == IntervalMode::CustomWindows || !config.custom_windows.empty()) {
        auto cw_res = CustomWindowSelector::select(
            events, ts_passed, config.custom_windows, config.timestamp_field, &diagnostics);
        window_passed = std::move(cw_res.selected_indices);
        event_to_window = std::move(cw_res.event_to_window_index);
        result.intervals = std::move(cw_res.intervals);
        result.excluded_events_count += cw_res.excluded_out_of_window;
    } else {
        window_passed = std::move(ts_passed);
    }

    // 4. InstrumentFilter
    InstrumentFilter inst_filter(config);
    std::vector<std::size_t> inst_passed;
    inst_passed.reserve(window_passed.size());
    for (std::size_t idx : window_passed) {
        auto dec = inst_filter.evaluate(events[idx], idx, &diagnostics);
        if (dec == InstrumentFilterDecision::Fail) {
            finalize_summary(false);
            return result;
        }
        if (dec == InstrumentFilterDecision::Exclude) {
            ++result.excluded_events_count;
            continue;
        }
        inst_passed.push_back(idx);
    }

    // 5. EventTypeFilter
    EventTypeFilter type_filter(config);
    std::vector<std::size_t> type_passed;
    type_passed.reserve(inst_passed.size());
    for (std::size_t idx : inst_passed) {
        auto dec = type_filter.evaluate(events[idx], idx, &diagnostics);
        if (dec == EventTypeFilterDecision::Fail) {
            finalize_summary(false);
            return result;
        }
        if (dec == EventTypeFilterDecision::Exclude) {
            ++result.excluded_events_count;
            continue;
        }
        type_passed.push_back(idx);
    }

    // 6. BoundedEventSelector
    auto bounded_res = BoundedEventSelector::select(
        events,
        type_passed,
        bounds,
        ordering_result,
        event_to_window.empty() ? nullptr : &event_to_window);

    result.excluded_events_count +=
        bounded_res.excluded_by_start_ordinal +
        bounded_res.excluded_by_global_cap +
        bounded_res.excluded_by_instrument_cap +
        bounded_res.excluded_by_window_cap;

    result.selected_indices = std::move(bounded_res.selected_indices);
    result.selected_events_count = result.selected_indices.size();

    // 7. Resolve non-custom intervals if needed
    if (result.intervals.empty() && config.interval_mode != IntervalMode::CustomWindows) {
        result.intervals = ReplayIntervalManager::resolve_intervals(config, events, manifest, &diagnostics);
    }

    // 8. Build M02.02-compatible OrderingResult and SelectedEventMeta
    result.filtered_ordering_result.ordered_events.reserve(result.selected_indices.size());
    result.selected_metadata.reserve(result.selected_indices.size());

    for (std::size_t out_idx = 0; out_idx < result.selected_indices.size(); ++out_idx) {
        std::size_t in_idx = result.selected_indices[out_idx];
        const auto& ev = events[in_idx];
        result.filtered_ordering_result.ordered_events.push_back(ev);

        if (ordering_result != nullptr && in_idx < ordering_result->decisions.size()) {
            result.filtered_ordering_result.decisions.push_back(ordering_result->decisions[in_idx]);
        }

        SelectedEventMeta meta;
        meta.input_index = in_idx;
        meta.output_index = out_idx;
        meta.event_id = ev.event_id;
        meta.source_id = ev.source.source_id;
        meta.instrument_id = ev.instrument_id;
        meta.event_type = ev.event_type;
        meta.timestamp_ns = extracted_ts[in_idx].value_or(0);
        meta.timestamp_field = config.timestamp_field;
        auto win_it = event_to_window.find(in_idx);
        if (win_it != event_to_window.end()) {
            meta.interval_index = win_it->second;
        }
        result.selected_metadata.push_back(std::move(meta));

        if (!result.summary.effective_start_ns.has_value() ||
            meta.timestamp_ns < *result.summary.effective_start_ns) {
            result.summary.effective_start_ns = meta.timestamp_ns;
        }
        if (!result.summary.effective_end_ns.has_value() ||
            meta.timestamp_ns > *result.summary.effective_end_ns) {
            result.summary.effective_end_ns = meta.timestamp_ns;
        }
    }

    if (config.fail_on_empty_selection && result.selected_indices.empty()) {
        ReplayWindowDiagnostic diag;
        diag.code = ReplayWindowDiagnosticCode::ZERO_SELECTED_EVENTS;
        diag.severity = DiagnosticSeverity::Error;
        diag.message = "Replay window selection produced zero events and fail_on_empty_selection is true";
        diagnostics.add(std::move(diag));
        finalize_summary(false);
        return result;
    }

    finalize_summary(true);
    return result;
}

} // namespace lob::replay::window
