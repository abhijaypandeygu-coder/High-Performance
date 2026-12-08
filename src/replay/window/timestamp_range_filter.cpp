#include "replay/window/timestamp_range_filter.hpp"

#include <string>

namespace lob::replay::window {

TimestampRangeFilter::TimestampRangeFilter(const ReplayWindowConfiguration& config)
    : field_(config.timestamp_field),
      start_ns_(config.replay_start_ns),
      end_ns_(config.replay_end_ns),
      inclusive_start_(config.inclusive_start),
      inclusive_end_(config.inclusive_end),
      missing_policy_(config.missing_timestamp_policy) {}

TimestampRangeFilter::TimestampRangeFilter(
    TimestampField field,
    std::optional<std::int64_t> start_ns,
    std::optional<std::int64_t> end_ns,
    bool inclusive_start,
    bool inclusive_end,
    MissingTimestampPolicy missing_policy)
    : field_(field),
      start_ns_(start_ns),
      end_ns_(end_ns),
      inclusive_start_(inclusive_start),
      inclusive_end_(inclusive_end),
      missing_policy_(missing_policy) {}

std::optional<std::int64_t> TimestampRangeFilter::extract_timestamp_ns(
    const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
    TimestampField field) noexcept {
    const auto& ts = [&]() -> const lob::ingestion::timestamps::NormalizedTimestamp& {
        switch (field) {
            case TimestampField::Exchange:
                return event.timestamps.exchange_timestamp;
            case TimestampField::Receive:
                return event.timestamps.receive_timestamp;
            case TimestampField::Ingestion:
                return event.timestamps.ingestion_timestamp;
        }
        return event.timestamps.exchange_timestamp;
    }();

    if (!ts.valid || !ts.epoch_nanoseconds.has_value()) {
        return std::nullopt;
    }
    return ts.epoch_nanoseconds;
}

TimestampFilterEvaluation TimestampRangeFilter::evaluate(
    const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
    std::size_t event_index,
    ReplayWindowDiagnosticsCollector* diagnostics) const {
    TimestampFilterEvaluation eval;
    const auto ts_opt = extract_timestamp_ns(event, field_);

    if (!ts_opt.has_value()) {
        eval.missing_or_invalid_timestamp = true;
        DiagnosticSeverity severity = DiagnosticSeverity::Warning;
        switch (missing_policy_) {
            case MissingTimestampPolicy::ExcludeAndReport:
                eval.decision = TimestampFilterDecision::Exclude;
                severity = DiagnosticSeverity::Warning;
                break;
            case MissingTimestampPolicy::Unresolved:
                eval.decision = TimestampFilterDecision::Unresolved;
                severity = DiagnosticSeverity::Warning;
                break;
            case MissingTimestampPolicy::RejectConfiguration:
            case MissingTimestampPolicy::FailSelection:
                eval.decision = TimestampFilterDecision::Fail;
                severity = DiagnosticSeverity::Error;
                break;
        }
        if (diagnostics != nullptr) {
            diagnostics->record(
                ReplayWindowDiagnosticCode::MISSING_TIMESTAMP,
                severity,
                "Event is missing or has invalid " + to_string(field_) + " timestamp",
                static_cast<std::uint64_t>(event_index),
                event.event_id,
                event.source.source_id,
                event.instrument_id,
                to_string(field_));
        }
        return eval;
    }

    const std::int64_t ts = *ts_opt;
    eval.timestamp_ns = ts;

    bool in_range = true;
    if (start_ns_.has_value()) {
        if (inclusive_start_ ? (ts < *start_ns_) : (ts <= *start_ns_)) {
            in_range = false;
        }
    }
    if (in_range && end_ns_.has_value()) {
        if (inclusive_end_ ? (ts > *end_ns_) : (ts >= *end_ns_)) {
            in_range = false;
        }
    }

    if (!in_range) {
        eval.out_of_range = true;
        eval.decision = TimestampFilterDecision::Exclude;
        if (diagnostics != nullptr) {
            diagnostics->record(
                ReplayWindowDiagnosticCode::OUT_OF_WINDOW_EVENT,
                DiagnosticSeverity::Info,
                "Event timestamp outside configured replay range",
                static_cast<std::uint64_t>(event_index),
                event.event_id,
                event.source.source_id,
                event.instrument_id,
                to_string(field_));
        }
        return eval;
    }

    eval.decision = TimestampFilterDecision::Include;
    return eval;
}

} // namespace lob::replay::window
