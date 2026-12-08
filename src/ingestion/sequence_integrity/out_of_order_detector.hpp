#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>

#include "ingestion/sequence_integrity/sequence_config.hpp"
#include "ingestion/sequence_integrity/sequence_scope.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"
#include "ingestion/timestamps/engine/timestamp_result.hpp"

namespace lob::ingestion::sequence_integrity {

struct TimestampSequenceRegression {
    bool exchange_timestamp_regressed{false};
    bool receive_timestamp_regressed{false};
    bool ingestion_timestamp_regressed{false};
    std::optional<std::int64_t> exchange_delta_ns;
    std::optional<std::int64_t> receive_delta_ns;
    std::optional<std::int64_t> ingestion_delta_ns;

    [[nodiscard]] bool any_regression() const noexcept {
        return exchange_timestamp_regressed ||
               receive_timestamp_regressed ||
               ingestion_timestamp_regressed;
    }
};

struct OrderingCheckResult {
    OrderingClassification classification{OrderingClassification::InOrder};
    SequenceDisposition disposition{SequenceDisposition::Accept};
    std::optional<std::uint64_t> highest_accepted_sequence;
    std::uint64_t sequence_lag{0};
    bool within_reorder_tolerance{true};
    TimestampSequenceRegression timestamp_regression;
    std::optional<SequenceAnomaly> anomaly;
};

class OutOfOrderDetector {
public:
    OutOfOrderDetector() = default;

    [[nodiscard]] OrderingCheckResult evaluate(
        const SequenceScopeKey& scope,
        std::uint64_t observed_sequence,
        std::uint64_t record_index,
        const std::optional<timestamps::NormalizedTimestampSet>& timestamps,
        const SequencePolicy& policy);

    void reset_scope(const SequenceScopeKey& scope);
    void reset_all();

    [[nodiscard]] std::optional<std::uint64_t> highest_accepted_sequence(
        const SequenceScopeKey& scope) const noexcept;
    [[nodiscard]] std::size_t scope_count() const noexcept { return scopes_.size(); }

private:
    struct ScopeState {
        bool initialized{false};
        std::uint64_t highest_sequence{0};
        std::optional<std::int64_t> highest_seq_exchange_ts_ns;
        std::optional<std::int64_t> highest_seq_receive_ts_ns;
        std::optional<std::int64_t> highest_seq_ingestion_ts_ns;
    };

    static TimestampSequenceRegression check_timestamp_regression(
        const ScopeState& state,
        const std::optional<timestamps::NormalizedTimestampSet>& timestamps) noexcept;

    static void update_highest_timestamps(
        ScopeState& state,
        const std::optional<timestamps::NormalizedTimestampSet>& timestamps) noexcept;

    static std::optional<std::int64_t> primary_timestamp_ns(
        const std::optional<timestamps::NormalizedTimestampSet>& timestamps) noexcept;

    std::unordered_map<SequenceScopeKey, ScopeState> scopes_;
    std::uint64_t anomaly_counter_{0};
};

} // namespace lob::ingestion::sequence_integrity
