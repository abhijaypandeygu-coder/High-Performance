#include "replay/ordering/event_tie_breaker.hpp"

#include <optional>

namespace lob::replay::ordering {
namespace {

template <typename T>
int cmp_val(const T& a, const T& b) {
    if (a < b) return -1;
    if (b < a) return 1;
    return 0;
}

int cmp_opt_u64(const std::optional<std::uint64_t>& a, const std::optional<std::uint64_t>& b) {
    if (a.has_value() != b.has_value()) {
        // Present sequence numbers sort before missing ones.
        return a.has_value() ? -1 : 1;
    }
    if (!a.has_value()) {
        return 0;
    }
    return cmp_val(*a, *b);
}

} // namespace

EventTieBreaker::EventTieBreaker(const OrderingConfiguration& config)
    : hierarchy_(config.tie_breakers) {}

TieBreakComparison EventTieBreaker::compare(
    const TieBreakCandidate& lhs,
    const TieBreakCandidate& rhs) const {
    for (const auto tb : hierarchy_) {
        int c = 0;
        switch (tb) {
            case TieBreakerType::SourcePriority:
                // Lower int = higher priority = sorts earlier.
                c = cmp_val(lhs.source_priority, rhs.source_priority);
                break;
            case TieBreakerType::SourceId:
                if (lhs.event && rhs.event) {
                    c = cmp_val(lhs.event->source.source_id, rhs.event->source.source_id);
                }
                break;
            case TieBreakerType::SourceSequence:
                if (lhs.event && rhs.event) {
                    c = cmp_opt_u64(lhs.event->sequence.sequence_number,
                                    rhs.event->sequence.sequence_number);
                }
                break;
            case TieBreakerType::SessionId:
                c = cmp_val(lhs.session_id, rhs.session_id);
                break;
            case TieBreakerType::InstrumentId:
                if (lhs.event && rhs.event) {
                    c = cmp_val(lhs.event->instrument_id, rhs.event->instrument_id);
                }
                break;
            case TieBreakerType::SourceRecordId:
                if (lhs.event && rhs.event) {
                    c = cmp_val(lhs.event->source.source_record_index,
                                rhs.event->source.source_record_index);
                }
                break;
            case TieBreakerType::StableInputOrdinal:
                c = cmp_val(lhs.input_ordinal, rhs.input_ordinal);
                break;
        }
        if (c != 0) {
            return TieBreakComparison{c, to_string(tb)};
        }
    }
    return TieBreakComparison{0, ""};
}

bool EventTieBreaker::is_less(
    const TieBreakCandidate& lhs,
    const TieBreakCandidate& rhs) const {
    return compare(lhs, rhs).ordering < 0;
}

} // namespace lob::replay::ordering
