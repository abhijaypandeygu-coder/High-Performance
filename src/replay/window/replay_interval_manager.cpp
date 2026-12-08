#include "replay/window/replay_interval_manager.hpp"

#include <algorithm>
#include <limits>

#include "replay/window/custom_window_selector.hpp"

namespace lob::replay::window {
namespace {

std::pair<std::optional<std::int64_t>, std::optional<std::int64_t>> compute_event_time_bounds(
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
    TimestampField field) noexcept {
    std::optional<std::int64_t> min_ts;
    std::optional<std::int64_t> max_ts;
    for (const auto& ev : events) {
        const auto ts = CustomWindowSelector::extract_timestamp(ev, field);
        if (!ts.has_value()) {
            continue;
        }
        if (!min_ts.has_value() || *ts < *min_ts) {
            min_ts = *ts;
        }
        if (!max_ts.has_value() || *ts > *max_ts) {
            max_ts = *ts;
        }
    }
    return {min_ts, max_ts};
}

const lob::ingestion::data_quality::TimeRange& select_manifest_range(
    const lob::ingestion::data_quality::SourceCoverageReport& coverage,
    TimestampField field) noexcept {
    switch (field) {
        case TimestampField::Exchange:
            return coverage.observed_exchange_range;
        case TimestampField::Receive:
            return coverage.observed_receive_range;
        case TimestampField::Ingestion:
            return coverage.observed_ingestion_range;
    }
    return coverage.observed_exchange_range;
}

} // namespace

std::optional<std::int64_t> ReplayIntervalManager::duration_to_ns(
    std::uint64_t value,
    DurationUnit unit) noexcept {
    std::uint64_t multiplier = 1;
    switch (unit) {
        case DurationUnit::Nanoseconds:
            multiplier = 1ULL;
            break;
        case DurationUnit::Microseconds:
            multiplier = 1'000ULL;
            break;
        case DurationUnit::Milliseconds:
            multiplier = 1'000'000ULL;
            break;
        case DurationUnit::Seconds:
            multiplier = 1'000'000'000ULL;
            break;
        case DurationUnit::Minutes:
            multiplier = 60ULL * 1'000'000'000ULL;
            break;
        case DurationUnit::Hours:
            multiplier = 3'600ULL * 1'000'000'000ULL;
            break;
        case DurationUnit::Days:
            multiplier = 86'400ULL * 1'000'000'000ULL;
            break;
    }

    constexpr auto kMaxInt64 = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
    if (value > kMaxInt64 / multiplier) {
        return std::nullopt;
    }
    return static_cast<std::int64_t>(value * multiplier);
}

std::vector<ReplayInterval> ReplayIntervalManager::resolve_intervals(
    const ReplayWindowConfiguration& config,
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
    const lob::ingestion::data_quality::DatasetManifest* manifest,
    ReplayWindowDiagnosticsCollector* diagnostics) {
    std::vector<ReplayInterval> intervals;

    switch (config.interval_mode) {
        case IntervalMode::ExplicitRange: {
            const auto [min_ts, max_ts] = compute_event_time_bounds(events, config.timestamp_field);
            const std::optional<std::int64_t> start_ns = config.replay_start_ns.has_value()
                ? config.replay_start_ns
                : min_ts;
            const std::optional<std::int64_t> end_ns = config.replay_end_ns.has_value()
                ? config.replay_end_ns
                : max_ts;

            if (start_ns.has_value() && end_ns.has_value()) {
                ReplayInterval interval;
                interval.index = 0;
                interval.start_ns = *start_ns;
                interval.end_ns = *end_ns;
                interval.inclusive_start = config.inclusive_start;
                interval.inclusive_end = config.inclusive_end;
                interval.label = "explicit_range";
                intervals.push_back(std::move(interval));
            }
            break;
        }

        case IntervalMode::FixedDuration: {
            const auto duration_ns = duration_to_ns(
                config.interval_duration_value,
                config.interval_duration_unit);
            if (!duration_ns.has_value() || *duration_ns <= 0) {
                if (diagnostics != nullptr) {
                    diagnostics->record(
                        ReplayWindowDiagnosticCode::INVALID_INTERVAL_DURATION,
                        DiagnosticSeverity::Error,
                        "Invalid fixed duration interval");
                }
                break;
            }

            const auto [min_ts, max_ts] = compute_event_time_bounds(events, config.timestamp_field);
            const std::optional<std::int64_t> start_ns = config.replay_start_ns.has_value()
                ? config.replay_start_ns
                : min_ts;
            if (!start_ns.has_value()) {
                break;
            }

            std::int64_t end_ns = 0;
            if (*start_ns > std::numeric_limits<std::int64_t>::max() - *duration_ns) {
                end_ns = std::numeric_limits<std::int64_t>::max();
            } else {
                end_ns = *start_ns + *duration_ns;
            }
            if (config.replay_end_ns.has_value()) {
                end_ns = std::min(end_ns, *config.replay_end_ns);
            }

            ReplayInterval interval;
            interval.index = 0;
            interval.start_ns = *start_ns;
            interval.end_ns = end_ns;
            interval.inclusive_start = config.inclusive_start;
            interval.inclusive_end = config.inclusive_end;
            interval.label = "fixed_duration";
            intervals.push_back(std::move(interval));
            break;
        }

        case IntervalMode::CustomWindows: {
            intervals.reserve(config.custom_windows.size());
            for (std::size_t i = 0; i < config.custom_windows.size(); ++i) {
                ReplayInterval interval;
                interval.index = static_cast<std::uint64_t>(i);
                interval.start_ns = config.custom_windows[i].start_ns;
                interval.end_ns = config.custom_windows[i].end_ns;
                interval.inclusive_start = config.custom_windows[i].inclusive_start;
                interval.inclusive_end = config.custom_windows[i].inclusive_end;
                interval.label = config.custom_windows[i].label;
                intervals.push_back(std::move(interval));
            }
            break;
        }

        case IntervalMode::DatasetRange: {
            std::optional<std::int64_t> start_ns;
            std::optional<std::int64_t> end_ns;

            if (manifest != nullptr) {
                const auto& range = select_manifest_range(manifest->coverage, config.timestamp_field);
                start_ns = range.start_ns;
                end_ns = range.end_ns;
            }

            if (!start_ns.has_value() || !end_ns.has_value()) {
                const auto [min_ts, max_ts] = compute_event_time_bounds(events, config.timestamp_field);
                if (!start_ns.has_value()) {
                    start_ns = min_ts;
                }
                if (!end_ns.has_value()) {
                    end_ns = max_ts;
                }
            }

            if (start_ns.has_value() && end_ns.has_value()) {
                ReplayInterval interval;
                interval.index = 0;
                interval.start_ns = *start_ns;
                interval.end_ns = *end_ns;
                interval.inclusive_start = config.inclusive_start;
                interval.inclusive_end = config.inclusive_end;
                interval.label = "dataset_range";
                intervals.push_back(std::move(interval));
            } else if (diagnostics != nullptr) {
                diagnostics->record(
                    ReplayWindowDiagnosticCode::DATASET_RANGE_UNAVAILABLE,
                    DiagnosticSeverity::Warning,
                    "Dataset range unavailable from manifest or events");
            }
            break;
        }
    }

    return intervals;
}

} // namespace lob::replay::window
