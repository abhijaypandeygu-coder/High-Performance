#include "replay/ordering/sequence_ordering_policy.hpp"

#include <limits>
#include <optional>

namespace lob::replay::ordering {

namespace {

std::optional<std::int64_t> extract_fallback_timestamp(
    const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
    const OrderingConfiguration& config) {
    for (const auto field : config.fallback_timestamp_fields) {
        switch (field) {
            case TimestampField::Exchange:
                if (event.timestamps.exchange_timestamp.epoch_nanoseconds.has_value()) {
                    return event.timestamps.exchange_timestamp.epoch_nanoseconds;
                }
                break;
            case TimestampField::Receive:
                if (event.timestamps.receive_timestamp.epoch_nanoseconds.has_value()) {
                    return event.timestamps.receive_timestamp.epoch_nanoseconds;
                }
                break;
            case TimestampField::Ingestion:
                if (event.timestamps.ingestion_timestamp.epoch_nanoseconds.has_value()) {
                    return event.timestamps.ingestion_timestamp.epoch_nanoseconds;
                }
                break;
        }
    }
    return event.primary_event_time_ns;
}

} // namespace

std::string SequenceOrderingPolicy::name() const {
    return "SequenceFirst";
}

std::vector<OrderingKeyEntry> SequenceOrderingPolicy::precompute_keys(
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
                "Unknown source_id '" + event.source.source_id + "' in SequenceFirst policy",
                entry.original_input_ordinal,
                event.event_id,
                event.source.source_id,
                event.instrument_id,
                entry.scope_id);
        }

        if (event.sequence.sequence_number.has_value()) {
            const std::uint64_t seq = *event.sequence.sequence_number;
            entry.primary_key_i64 = seq > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())
                ? std::numeric_limits<std::int64_t>::max()
                : static_cast<std::int64_t>(seq);
            entry.secondary_key_u64 = seq;
            entry.valid_primary_key = true;
        } else {
            const auto severity = (config.missing_sequence_policy == MissingFieldPolicy::FailFast)
                ? DiagnosticSeverity::Fatal
                : ((config.missing_sequence_policy == MissingFieldPolicy::Reject)
                    ? DiagnosticSeverity::Error
                    : DiagnosticSeverity::Warning);
            diagnostics.record(
                OrderingDiagnosticCode::MISSING_SEQUENCE_NUMBER,
                severity,
                "Missing sequence_number for event '" + event.event_id + "'",
                entry.original_input_ordinal,
                event.event_id,
                event.source.source_id,
                event.instrument_id,
                entry.scope_id);

            switch (config.missing_sequence_policy) {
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
                    if (fb_ts.has_value()) {
                        entry.primary_key_i64 = *fb_ts;
                        entry.valid_primary_key = true;
                    } else {
                        entry.primary_key_i64 = static_cast<std::int64_t>(entry.original_input_ordinal);
                        entry.valid_primary_key = true;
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

bool SequenceOrderingPolicy::compare(
    const OrderingKeyEntry& lhs,
    const OrderingKeyEntry& rhs,
    const EventTieBreaker& tie_breaker) const {
    if (lhs.valid_primary_key != rhs.valid_primary_key) {
        return lhs.valid_primary_key;
    }
    if (lhs.primary_key_i64 != rhs.primary_key_i64) {
        return lhs.primary_key_i64 < rhs.primary_key_i64;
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
