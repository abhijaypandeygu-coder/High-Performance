#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/ordering/event_tie_breaker.hpp"
#include "replay/ordering/ordering_config.hpp"
#include "replay/ordering/ordering_diagnostics.hpp"
#include "replay/ordering/ordering_types.hpp"
#include "replay/ordering/source_priority_resolver.hpp"

namespace lob::replay::ordering {

struct OrderingKeyEntry {
    std::uint64_t original_input_ordinal{0};
    std::int64_t primary_key_i64{0};
    std::uint64_t secondary_key_u64{0};
    std::int32_t resolved_source_priority{0};
    std::string scope_id;
    bool valid_primary_key{false};
    bool accepted{true};
    bool unresolved{false};
    bool fail_fast{false};
    const lob::ingestion::event_normalization::NormalizedMarketEvent* event{nullptr};
};

[[nodiscard]] inline std::string compute_sequence_scope_id(
    const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
    SequenceScopeMode mode) {
    const std::string session_id =
        event.source.feed_id.empty() ? std::string("default") : event.source.feed_id;

    switch (mode) {
        case SequenceScopeMode::PerSource:
            return event.source.source_id;
        case SequenceScopeMode::PerSourceInstrument:
            return event.source.source_id + "|" + event.instrument_id;
        case SequenceScopeMode::PerSourceSession:
            return event.source.source_id + "|" + session_id;
        case SequenceScopeMode::PerInstrumentSession:
            return event.instrument_id + "|" + session_id;
        case SequenceScopeMode::UpstreamScopeId:
            if (!event.sequence.scope_id.empty()) {
                return event.sequence.scope_id;
            }
            return event.source.source_id + "|" + event.instrument_id;
    }
    return event.source.source_id + "|" + event.instrument_id;
}

class IEventOrderingPolicy {
public:
    virtual ~IEventOrderingPolicy() = default;

    [[nodiscard]] virtual std::string name() const = 0;

    [[nodiscard]] virtual std::vector<OrderingKeyEntry> precompute_keys(
        const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
        const OrderingConfiguration& config,
        const SourcePriorityResolver& priority_resolver,
        OrderingDiagnosticsCollector& diagnostics) const = 0;

    [[nodiscard]] virtual bool compare(
        const OrderingKeyEntry& lhs,
        const OrderingKeyEntry& rhs,
        const EventTieBreaker& tie_breaker) const = 0;
};

} // namespace lob::replay::ordering
