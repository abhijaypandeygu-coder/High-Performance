#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "ingestion/sequence_integrity/sequence_types.hpp"
#include "ingestion/sources/common/raw_market_record.hpp"

namespace lob::ingestion::sequence_integrity {

struct EventFingerprintConfig {
    bool include_source_id{true};
    bool include_instrument_id{true};
    bool include_event_type{true};
    bool include_side{true};
    bool include_price{true};
    bool include_quantity{true};
    bool include_order_id{true};
    bool include_source_timestamp{true};
    bool include_source_sequence{false};
    bool include_source_metadata{false};
    bool prefer_internal_instrument_id{true};
};

class EventFingerprintGenerator {
public:
    explicit EventFingerprintGenerator(EventFingerprintConfig config = {});

    [[nodiscard]] std::uint64_t compute(const sources::RawMarketRecord& record) const noexcept;
    [[nodiscard]] std::string compute_hex(const sources::RawMarketRecord& record) const;

    [[nodiscard]] std::uint64_t compute(const SequenceObservation& observation) const noexcept;
    [[nodiscard]] std::string compute_hex(const SequenceObservation& observation) const;

    [[nodiscard]] static std::uint64_t fnv1a_64(std::string_view data,
                                                std::uint64_t seed = kFnvOffsetBasis) noexcept;
    [[nodiscard]] static std::uint64_t splitmix64(std::uint64_t x) noexcept;
    [[nodiscard]] static std::string to_hex(std::uint64_t value);

    [[nodiscard]] const EventFingerprintConfig& config() const noexcept { return config_; }

private:
    static constexpr std::uint64_t kFnvOffsetBasis = 14695981039346656037ULL;
    static constexpr std::uint64_t kFnvPrime = 1099511628211ULL;

    static void hash_field(std::uint64_t& state,
                           std::string_view tag,
                           std::string_view value) noexcept;
    static void hash_int64(std::uint64_t& state,
                           std::string_view tag,
                           std::int64_t value) noexcept;
    static void hash_uint64(std::uint64_t& state,
                            std::string_view tag,
                            std::uint64_t value) noexcept;

    EventFingerprintConfig config_;
};

} // namespace lob::ingestion::sequence_integrity
