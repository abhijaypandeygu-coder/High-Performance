#include "replay/ordering/event_order_validator.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>

namespace lob::replay::ordering {

namespace {

[[nodiscard]] std::optional<std::int64_t> extract_timestamp_ns(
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

} // namespace

bool EventOrderValidator::validate_pre_order(
    const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
    const OrderingConfiguration& config,
    const SourcePriorityResolver& priority_resolver,
    OrderingDiagnosticsCollector& diagnostics) const {
    bool ok = true;

    std::unordered_map<std::string, std::int64_t> last_ts_by_source;
    std::unordered_map<std::string, std::uint64_t> max_seq_by_scope;
    std::unordered_map<std::string, std::unordered_set<std::uint64_t>> seen_seq_by_scope;
    std::unordered_map<std::string, std::unordered_map<std::uint64_t, std::string>> seq_source_by_instrument;

    for (std::uint64_t i = 0; i < events.size(); ++i) {
        const auto& ev = events[i];
        const std::string scope_id = compute_sequence_scope_id(ev, config.sequence_scope_mode);

        // Check source priority validity
        const auto resolved_prio = priority_resolver.lookup_priority(ev.source.source_id);
        if (resolved_prio.has_value() && !config.allow_negative_priorities && *resolved_prio < 0) {
            diagnostics.record(
                OrderingDiagnosticCode::INVALID_SOURCE_PRIORITY,
                DiagnosticSeverity::Error,
                "Negative source priority is not allowed",
                i,
                ev.event_id,
                ev.source.source_id,
                ev.instrument_id,
                scope_id);
            ok = false;
        }

        // Check timestamp regression in input stream
        if (config.detect_timestamp_regression) {
            const auto ts = extract_timestamp_ns(ev, config.primary_timestamp_field);
            if (ts.has_value()) {
                auto it = last_ts_by_source.find(ev.source.source_id);
                if (it != last_ts_by_source.end() && *ts < it->second) {
                    diagnostics.record(
                        OrderingDiagnosticCode::TIMESTAMP_REGRESSION,
                        DiagnosticSeverity::Warning,
                        "Input timestamp regression detected for source",
                        i,
                        ev.event_id,
                        ev.source.source_id,
                        ev.instrument_id,
                        scope_id);
                }
                if (it == last_ts_by_source.end() || *ts > it->second) {
                    last_ts_by_source[ev.source.source_id] = *ts;
                }
            }
        }

        // Check sequence continuity, duplicates, and cross-source conflicts
        if (ev.sequence.sequence_number.has_value()) {
            const std::uint64_t seq = *ev.sequence.sequence_number;

            if (config.detect_duplicate_sequence) {
                auto& seen = seen_seq_by_scope[scope_id];
                if (!seen.insert(seq).second) {
                    diagnostics.record(
                        OrderingDiagnosticCode::DUPLICATE_SEQUENCE,
                        DiagnosticSeverity::Warning,
                        "Duplicate sequence number in scope",
                        i,
                        ev.event_id,
                        ev.source.source_id,
                        ev.instrument_id,
                        scope_id);
                }
            }

            if (config.detect_sequence_regression) {
                auto it = max_seq_by_scope.find(scope_id);
                if (it != max_seq_by_scope.end() && seq < it->second) {
                    diagnostics.record(
                        OrderingDiagnosticCode::SEQUENCE_REGRESSION,
                        DiagnosticSeverity::Warning,
                        "Input sequence regression detected in scope",
                        i,
                        ev.event_id,
                        ev.source.source_id,
                        ev.instrument_id,
                        scope_id);
                }
                if (it == max_seq_by_scope.end() || seq > it->second) {
                    max_seq_by_scope[scope_id] = seq;
                }
            }

            // Cross-source sequence conflict check (same instrument, same sequence, different source)
            if (!ev.instrument_id.empty()) {
                auto& inst_map = seq_source_by_instrument[ev.instrument_id];
                auto it = inst_map.find(seq);
                if (it != inst_map.end() && it->second != ev.source.source_id) {
                    const auto sev = config.fail_on_cross_source_sequence_conflict
                        ? DiagnosticSeverity::Error
                        : DiagnosticSeverity::Warning;
                    diagnostics.record(
                        OrderingDiagnosticCode::CROSS_SOURCE_SEQUENCE_CONFLICT,
                        sev,
                        "Cross-source sequence conflict for instrument",
                        i,
                        ev.event_id,
                        ev.source.source_id,
                        ev.instrument_id,
                        scope_id);
                    if (config.fail_on_cross_source_sequence_conflict) {
                        ok = false;
                    }
                } else if (it == inst_map.end()) {
                    inst_map.emplace(seq, ev.source.source_id);
                }
            }
        }
    }

    return ok;
}

bool EventOrderValidator::validate_post_order(
    const std::vector<OrderingKeyEntry>& ordered_entries,
    const OrderingConfiguration& config,
    const EventTieBreaker& tie_breaker,
    OrderingDiagnosticsCollector& diagnostics) const {
    bool ok = true;

    std::optional<std::int64_t> prev_primary_key;
    std::unordered_map<std::string, std::uint64_t> last_seq_by_scope;

    for (std::size_t i = 0; i < ordered_entries.size(); ++i) {
        const auto& entry = ordered_entries[i];
        if (!entry.accepted || entry.event == nullptr) {
            continue;
        }
        const auto& ev = *entry.event;

        if (!config.allow_negative_priorities && entry.resolved_source_priority < 0) {
            diagnostics.record(
                OrderingDiagnosticCode::INVALID_SOURCE_PRIORITY,
                DiagnosticSeverity::Error,
                "Post-order entry has negative source priority",
                entry.original_input_ordinal,
                ev.event_id,
                ev.source.source_id,
                ev.instrument_id,
                entry.scope_id);
            ok = false;
        }

        if (entry.valid_primary_key) {
            if (prev_primary_key.has_value() && entry.primary_key_i64 < *prev_primary_key) {
                diagnostics.record(
                    OrderingDiagnosticCode::TIMESTAMP_REGRESSION,
                    DiagnosticSeverity::Error,
                    "Post-order primary key monotonicity violated",
                    entry.original_input_ordinal,
                    ev.event_id,
                    ev.source.source_id,
                    ev.instrument_id,
                    entry.scope_id);
                ok = false;
            }
            prev_primary_key = entry.primary_key_i64;
        }

        if (ev.sequence.sequence_number.has_value()) {
            const std::uint64_t seq = *ev.sequence.sequence_number;
            auto it = last_seq_by_scope.find(entry.scope_id);
            if (it != last_seq_by_scope.end()) {
                if (config.detect_sequence_regression && seq < it->second) {
                    diagnostics.record(
                        OrderingDiagnosticCode::SEQUENCE_REGRESSION,
                        DiagnosticSeverity::Warning,
                        "Post-order sequence regression in scope",
                        entry.original_input_ordinal,
                        ev.event_id,
                        ev.source.source_id,
                        ev.instrument_id,
                        entry.scope_id);
                }
            }
            last_seq_by_scope[entry.scope_id] = seq;
        }

        if (i > 0) {
            const auto& prev = ordered_entries[i - 1];
            if (prev.accepted && prev.event != nullptr &&
                prev.valid_primary_key && entry.valid_primary_key &&
                prev.primary_key_i64 == entry.primary_key_i64 &&
                prev.secondary_key_u64 == entry.secondary_key_u64) {
                if (config.detect_duplicate_ordering_key) {
                    diagnostics.record(
                        OrderingDiagnosticCode::DUPLICATE_ORDERING_KEY,
                        DiagnosticSeverity::Warning,
                        "Duplicate ordering key detected in post-order output",
                        entry.original_input_ordinal,
                        ev.event_id,
                        ev.source.source_id,
                        ev.instrument_id,
                        entry.scope_id);
                }

                // Check if tie remained unresolved
                const TieBreakCandidate lhs_cand{
                    prev.event,
                    prev.resolved_source_priority,
                    prev.event->source.feed_id,
                    prev.original_input_ordinal};
                const TieBreakCandidate rhs_cand{
                    entry.event,
                    entry.resolved_source_priority,
                    ev.source.feed_id,
                    entry.original_input_ordinal};
                const auto tb = tie_breaker.compare(lhs_cand, rhs_cand);
                if (tb.ordering == 0) {
                    diagnostics.record(
                        OrderingDiagnosticCode::UNRESOLVED_TIE,
                        DiagnosticSeverity::Warning,
                        "Unresolved tie between adjacent ordered events",
                        entry.original_input_ordinal,
                        ev.event_id,
                        ev.source.source_id,
                        ev.instrument_id,
                        entry.scope_id);
                }
            }
        }
    }

    return ok;
}

} // namespace lob::replay::ordering
