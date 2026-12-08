#include "replay/window/instrument_filter.hpp"

#include <cstdint>

namespace lob::replay::window {

InstrumentFilter::InstrumentFilter(const ReplayWindowConfiguration& config)
    : InstrumentFilter(
          config.instrument_filter_mode,
          config.instrument_ids,
          config.unknown_instrument_policy) {}

InstrumentFilter::InstrumentFilter(
    FilterMode mode,
    const std::vector<std::string>& instrument_ids,
    UnknownIdentifierPolicy unknown_policy)
    : mode_(mode),
      instrument_ids_(instrument_ids.begin(), instrument_ids.end()),
      unknown_policy_(unknown_policy) {}

InstrumentFilterDecision InstrumentFilter::evaluate(
    const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
    std::size_t event_index,
    ReplayWindowDiagnosticsCollector* diagnostics) const {
    if (event.instrument_id.empty()) {
        if (unknown_policy_ == UnknownIdentifierPolicy::RejectConfiguration) {
            if (diagnostics != nullptr) {
                diagnostics->record(
                    ReplayWindowDiagnosticCode::UNKNOWN_INSTRUMENT_ID,
                    DiagnosticSeverity::Error,
                    "Event has empty/unknown instrument_id",
                    static_cast<std::uint64_t>(event_index),
                    event.event_id,
                    event.source.source_id,
                    event.instrument_id,
                    "instrument_id");
            }
            return InstrumentFilterDecision::Fail;
        }
        if (unknown_policy_ == UnknownIdentifierPolicy::ExcludeAndReport) {
            if (diagnostics != nullptr) {
                diagnostics->record(
                    ReplayWindowDiagnosticCode::UNKNOWN_INSTRUMENT_ID,
                    DiagnosticSeverity::Warning,
                    "Event excluded due to empty/unknown instrument_id",
                    static_cast<std::uint64_t>(event_index),
                    event.event_id,
                    event.source.source_id,
                    event.instrument_id,
                    "instrument_id");
            }
            return InstrumentFilterDecision::Exclude;
        }
    }

    switch (mode_) {
        case FilterMode::All:
            return InstrumentFilterDecision::Include;
        case FilterMode::Include:
            // Empty include list excludes all instruments (empty include != all).
            return instrument_ids_.contains(event.instrument_id)
                       ? InstrumentFilterDecision::Include
                       : InstrumentFilterDecision::Exclude;
        case FilterMode::Exclude:
            return instrument_ids_.contains(event.instrument_id)
                       ? InstrumentFilterDecision::Exclude
                       : InstrumentFilterDecision::Include;
    }
    return InstrumentFilterDecision::Exclude;
}

} // namespace lob::replay::window
