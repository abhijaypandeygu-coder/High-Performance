#include "replay/ordering/composite_ordering_policy.hpp"

#include <limits>
#include <optional>

namespace lob::replay::ordering {

namespace {

std::optional<std::int64_t> extract_timestamp_field(
    const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
    TimestampField field) {
    switch (field) {
        case TimestampField::Exchange:
            return event.timestamps.exchange_timestamp.epoch_nanoseconds;
        case TimestampField::Receive:
            return event.timestamps.receive_timestamp.epoch_nanoseconds;
        case TimestampField::Ingestion:
            return event.timestamps.ingestion_timestamp.epoch_nanoseconds;
    }
    return std::nullopt;
}

std::optional<std::int64_t> extract_fallback_timestamp(
    const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
    const OrderingConfiguration& config) {
    for (const auto field : config.fallback_timestamp_fields) {
        const auto ts = extract_timestamp_field(event, field);
        if (ts.has_value()) {
            return ts;
        }
    }
    return event.primary_event_time_ns;
}

} // namespace

std::string CompositeOrderingPolicy::name() const {
    return "Composite";
}

std::vector<OrderingKeyEntry> CompositeOrderingPolicy::precompute_keys(
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
    const OrderingConfiguration& config,
    const SourcePriorityResolver& priority_resolver,
    OrderingDiagnosticsCollector& diagnostics) const {
    std::vector<OrderingKeyEntry> entries;
    entries.reserve(events.size());

    for (std::size_t i = 0; i < events.size(); ++i) {
        const auto& event = events[i];
        OrderingKeyEntry entry;
        entry.original_input_ordinal = static_cast<std::uint64_t>(i);
        entry.event = &event;
        entry.scope_id = compute_sequence_scope_id(event, config.sequence_scope_mode);
        entry.secondary_key_u64 = event.sequence.sequence_number.value_or(0);

        const auto prio_res = priority_resolver.resolve(event.source.source_id);
        entry.resolved_source_priority = prio_res.priority;
        entry.accepted = prio_res.accepted;
        entry.unresolved = prio_res.unresolved;
        entry.fail_fast = prio_res.fail_fast;

        if (!prio_res.known_source) {
            const auto severity = prio_res.fail_fast
                ? DiagnosticSeverity::Fatal
                : (prio_res.accepted ? DiagnosticSeverity::Warning : DiagnosticSeverity::Error);
            diagnostics.record(
                OrderingDiagnosticCode::UNKNOWN_SOURCE,
                severity,
                "Unknown source_id '" + event.source.source_id + "' in Composite policy",
                entry.original_input_ordinal,
                event.event_id,
                event.source.source_id,
                event.instrument_id,
                entry.scope_id);
        }

        const auto primary_ts = extract_timestamp_field(event, config.primary_timestamp_field);
        if (primary_ts.has_value() && *primary_ts >= 0) {
            entry.primary_key_i64 = *primary_ts;
            entry.valid_primary_key = true;
        } else {
            const auto severity = (config.missing_timestamp_policy == MissingFieldPolicy::FailFast)
                ? DiagnosticSeverity::Fatal
                : ((config.missing_timestamp_policy == MissingFieldPolicy::Reject)
                    ? DiagnosticSeverity::Error
                    : DiagnosticSeverity::Warning);
            diagnostics.record(
                OrderingDiagnosticCode::MISSING_PRIMARY_TIMESTAMP,
                severity,
                "Missing or invalid primary timestamp (" + to_string(config.primary_timestamp_field) +
                    ") for event '" + event.event_id + "'",
                entry.original_input_ordinal,
                event.event_id,
                event.source.source_id,
                event.instrument_id,
                entry.scope_id);

            switch (config.missing_timestamp_policy) {
                case MissingFieldPolicy::Reject:
                    entry.accepted = false;
                    entry.valid_primary_key = false;
                    entry.primary_key_i64 = std::numeric_limits<std::int64_t>::max();
                    break;
                case MissingFieldPolicy::FailFast:
                    entry.accepted = false;
                    entry.fail_fast = true;
                    entry.valid_primary_key = false;
                    entry.primary_key_i64 = std::numeric_limits<std::int64_t>::max();
                    break;
                case MissingFieldPolicy::Unresolved:
                    entry.unresolved = true;
                    entry.valid_primary_key = false;
                    entry.primary_key_i64 = std::numeric_limits<std::int64_t>::max();
                    break;
                case MissingFieldPolicy::Fallback: {
                    const auto fb_ts = extract_fallback_timestamp(event, config);
                    if (fb_ts.has_value() && *fb_ts >= 0) {
                        entry.primary_key_i64 = *fb_ts;
                        entry.valid_primary_key = true;
                    } else {
                        entry.valid_primary_key = false;
                        entry.primary_key_i64 = std::numeric_limits<std::int64_t>::max();
                    }
                    break;
                }
                case MissingFieldPolicy::WarnAndContinue:
                    entry.valid_primary_key = false;
                    entry.primary_key_i64 = std::numeric_limits<std::int64_t>::max();
                    break;
            }
        }

        entries.push_back(std::move(entry));
    }

    return entries;
}

bool CompositeOrderingPolicy::compare(
    const OrderingKeyEntry& lhs,
    const OrderingKeyEntry& rhs,
    const EventTieBreaker& tie_breaker) const {
    if (lhs.valid_primary_key != rhs.valid_primary_key) {
        return lhs.valid_primary_key;
    }
    if (lhs.primary_key_i64 != rhs.primary_key_i64) {
        return lhs.primary_key_i64 < rhs.primary_key_i64;
    }
    if (lhs.resolved_source_priority != rhs.resolved_source_priority) {
        return lhs.resolved_source_priority < rhs.resolved_source_priority;
    }
    if (lhs.secondary_key_u64 != rhs.secondary_key_u64) {
        return lhs.secondary_key_u64 < rhs.secondary_key_u64;
    }

    const TieBreakCandidate lhs_cand{
        lhs.event,
        lhs.resolved_source_priority,
        lhs.event != nullptr ? lhs.event->source.feed_id : std::string{},
        lhs.original_input_ordinal
    };
    const TieBreakCandidate rhs_cand{
        rhs.event,
        rhs.resolved_source_priority,
        rhs.event != nullptr ? rhs.event->source.feed_id : std::string{},
        rhs.original_input_ordinal
    };
    return tie_breaker.is_less(lhs_cand, rhs_cand);
}

} // namespace lob::replay::ordering
