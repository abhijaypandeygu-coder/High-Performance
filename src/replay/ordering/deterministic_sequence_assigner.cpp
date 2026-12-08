#include "replay/ordering/deterministic_sequence_assigner.hpp"

namespace lob::replay::ordering {

DeterministicSequenceAssigner::DeterministicSequenceAssigner(std::uint64_t initial_ordinal) noexcept
    : initial_ordinal_(initial_ordinal) {}

std::uint64_t DeterministicSequenceAssigner::initial_ordinal() const noexcept {
    return initial_ordinal_;
}

void DeterministicSequenceAssigner::assign(std::vector<OrderingDecision>& decisions) const noexcept {
    std::uint64_t next_ordinal = initial_ordinal_;
    for (auto& decision : decisions) {
        if (decision.accepted) {
            decision.output_ordinal = next_ordinal++;
        }
    }
}

void DeterministicSequenceAssigner::assign(
    const std::vector<OrderingKeyEntry>& ordered_entries,
    std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& ordered_events,
    std::vector<OrderingDecision>& decisions) const {
    ordered_events.clear();
    ordered_events.reserve(ordered_entries.size());
    decisions.clear();
    decisions.reserve(ordered_entries.size());

    std::uint64_t next_ordinal = initial_ordinal_;
    for (const auto& entry : ordered_entries) {
        if (!entry.accepted || entry.event == nullptr) {
            continue;
        }

        const auto& ev = *entry.event;
        // Preserve original source sequence_number on the event untouched
        ordered_events.push_back(ev);

        OrderingDecision decision;
        decision.input_ordinal = entry.original_input_ordinal;
        decision.output_ordinal = next_ordinal++;
        decision.event_id = ev.event_id;
        decision.source_id = ev.source.source_id;
        decision.instrument_id = ev.instrument_id;
        if (entry.valid_primary_key) {
            decision.selected_timestamp_ns = entry.primary_key_i64;
        }
        decision.sequence_number = ev.sequence.sequence_number;
        decision.sequence_scope = entry.scope_id;
        decision.source_priority = entry.resolved_source_priority;
        decision.accepted = entry.accepted;
        decision.unresolved = entry.unresolved;
        decisions.push_back(std::move(decision));
    }
}

} // namespace lob::replay::ordering
