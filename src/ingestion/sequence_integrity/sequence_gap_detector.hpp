#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>

#include "ingestion/sequence_integrity/sequence_config.hpp"
#include "ingestion/sequence_integrity/sequence_scope.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"

namespace lob::ingestion::sequence_integrity {

struct GapDetectorOptions {
    bool contiguous_numbering{true};
    std::uint64_t wraparound_uint32_high_water{0xFFFF0000ULL};
    std::uint64_t wraparound_uint32_low_water{0x0000FFFFULL};
    std::uint64_t wraparound_uint64_high_water{0xFFFFFFFFFFFF0000ULL};
    std::uint64_t wraparound_uint64_low_water{0x000000000000FFFFULL};
};

struct GapCheckResult {
    bool gap_detected{false};
    bool wraparound_detected{false};
    bool session_reset_applied{false};
    bool is_initial{false};
    std::optional<std::uint64_t> expected_sequence;
    std::optional<SequenceGap> gap;
    std::optional<SequenceAnomaly> anomaly;
    SequenceDisposition disposition{SequenceDisposition::Accept};
};

class SequenceGapDetector {
public:
    explicit SequenceGapDetector(GapDetectorOptions options = {});

    [[nodiscard]] GapCheckResult evaluate(
        const SequenceScopeKey& scope,
        std::uint64_t observed_sequence,
        std::uint64_t record_index,
        std::optional<std::int64_t> timestamp_ns,
        const SequencePolicy& policy);

    void notify_session_reset(const SequenceScopeKey& scope,
                              std::optional<std::uint64_t> expected_next_sequence = std::nullopt);

    void reset_scope(const SequenceScopeKey& scope);
    void reset_all();

    [[nodiscard]] std::optional<std::uint64_t> expected_next(
        const SequenceScopeKey& scope) const noexcept;
    [[nodiscard]] std::size_t scope_count() const noexcept { return scopes_.size(); }

    [[nodiscard]] static GapClassification classify_gap(
        std::uint64_t missing_count,
        const SequencePolicy& policy) noexcept;
    [[nodiscard]] static GapSeverity severity_for_gap(
        GapClassification classification) noexcept;

private:
    struct ScopeState {
        bool initialized{false};
        bool pending_session_reset{false};
        std::uint64_t last_highest_sequence{0};
        std::optional<std::uint64_t> expected_next_sequence;
    };

    [[nodiscard]] bool is_wraparound(std::uint64_t previous,
                                     std::uint64_t observed,
                                     const SequencePolicy& policy) const noexcept;
    [[nodiscard]] std::uint64_t next_expected_after(std::uint64_t seq,
                                                    const SequencePolicy& policy) const noexcept;

    GapDetectorOptions options_;
    std::unordered_map<SequenceScopeKey, ScopeState> scopes_;
    std::uint64_t gap_counter_{0};
    std::uint64_t anomaly_counter_{0};
};

} // namespace lob::ingestion::sequence_integrity
