#include "replay/window/event_type_filter.hpp"

#include <cstdint>

namespace lob::replay::window {

EventTypeFilter::EventTypeFilter(const ReplayWindowConfiguration& config)
    : EventTypeFilter(
          config.event_type_filter_mode,
          config.event_types,
          UnknownIdentifierPolicy::ExcludeAndReport) {}

EventTypeFilter::EventTypeFilter(
    FilterMode mode,
    const std::vector<lob::ingestion::event_normalization::CanonicalEventType>& event_types,
    UnknownIdentifierPolicy unknown_policy)
    : mode_(mode),
      event_types_(event_types.begin(), event_types.end()),
      unknown_policy_(unknown_policy) {}

EventTypeFilterDecision EventTypeFilter::evaluate(
    const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
    std::size_t event_index,
    ReplayWindowDiagnosticsCollector* diagnostics) const {
    using lob::ingestion::event_normalization::CanonicalEventType;

    if (event.event_type == CanonicalEventType::Unknown) {
        if (unknown_policy_ == UnknownIdentifierPolicy::RejectConfiguration) {
            if (diagnostics != nullptr) {
                diagnostics->record(
                    ReplayWindowDiagnosticCode::INVALID_CANONICAL_EVENT_TYPE,
                    DiagnosticSeverity::Error,
                    "Event has Unknown CanonicalEventType",
                    static_cast<std::uint64_t>(event_index),
                    event.event_id,
                    event.source.source_id,
                    event.instrument_id,
                    "event_type");
            }
            return EventTypeFilterDecision::Fail;
        }
        if (unknown_policy_ == UnknownIdentifierPolicy::ExcludeAndReport) {
            if (diagnostics != nullptr) {
                diagnostics->record(
                    ReplayWindowDiagnosticCode::INVALID_CANONICAL_EVENT_TYPE,
                    DiagnosticSeverity::Warning,
                    "Event excluded due to Unknown CanonicalEventType",
                    static_cast<std::uint64_t>(event_index),
                    event.event_id,
                    event.source.source_id,
                    event.instrument_id,
                    "event_type");
            }
            return EventTypeFilterDecision::Exclude;
        }
    }

    switch (mode_) {
        case FilterMode::All:
            return EventTypeFilterDecision::Include;
        case FilterMode::Include:
            return event_types_.contains(event.event_type)
                       ? EventTypeFilterDecision::Include
                       : EventTypeFilterDecision::Exclude;
        case FilterMode::Exclude:
            return event_types_.contains(event.event_type)
                       ? EventTypeFilterDecision::Exclude
                       : EventTypeFilterDecision::Include;
    }
    return EventTypeFilterDecision::Exclude;
}

} // namespace lob::replay::window
