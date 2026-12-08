#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "ingestion/sequence_integrity/sequence_scope.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"

namespace lob::ingestion::sequence_integrity {

struct ContinuitySummary {
    std::string scope_id;
    ContinuityState current_state{ContinuityState::Uninitialized};
    ContinuityState previous_state{ContinuityState::Uninitialized};
    std::uint64_t total_events{0};
    std::uint64_t in_order_events{0};
    std::uint64_t gap_events{0};
    std::uint64_t out_of_order_events{0};
    std::uint64_t duplicate_events{0};
    std::uint64_t invalid_events{0};
    std::uint64_t recovery_transitions{0};
    std::uint64_t state_transitions{0};
    std::optional<std::uint64_t> first_sequence;
    std::optional<std::uint64_t> last_sequence;
    std::uint64_t last_transition_record_index{0};
};

struct ContinuityTransitionResult {
    ContinuityState previous_state{ContinuityState::Uninitialized};
    ContinuityState new_state{ContinuityState::Uninitialized};
    bool transitioned{false};
    std::string reason;
};

class ContinuityValidator {
public:
    ContinuityValidator() = default;

    [[nodiscard]] ContinuityTransitionResult on_event(
        const SequenceScopeKey& scope,
        const ParsedSequence& parsed_sequence,
        OrderingClassification ordering,
        DuplicateClassification duplicate,
        bool gap_detected,
        std::uint64_t record_index);

    [[nodiscard]] ContinuityTransitionResult on_recovery_marker(
        const SequenceScopeKey& scope,
        const RecoveryMarker& marker);

    [[nodiscard]] ContinuityState state(const SequenceScopeKey& scope) const noexcept;
    [[nodiscard]] std::optional<ContinuitySummary> summary(
        const SequenceScopeKey& scope) const;
    [[nodiscard]] std::vector<ContinuitySummary> all_summaries() const;

    void reset_scope(const SequenceScopeKey& scope);
    void reset_all();

    [[nodiscard]] std::size_t scope_count() const noexcept { return summaries_.size(); }

private:
    static ContinuityTransitionResult apply_transition(
        ContinuitySummary& summary,
        ContinuityState next_state,
        std::uint64_t record_index,
        std::string reason);

    std::unordered_map<SequenceScopeKey, ContinuitySummary> summaries_;
};

} // namespace lob::ingestion::sequence_integrity
