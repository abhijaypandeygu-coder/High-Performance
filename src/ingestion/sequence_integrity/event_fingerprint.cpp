#include "ingestion/sequence_integrity/event_fingerprint.hpp"

#include <array>

namespace lob::ingestion::sequence_integrity {

EventFingerprintGenerator::EventFingerprintGenerator(EventFingerprintConfig config)
    : config_(config) {}

std::uint64_t EventFingerprintGenerator::fnv1a_64(std::string_view data,
                                                  std::uint64_t seed) noexcept {
    std::uint64_t hash = seed;
    for (unsigned char c : data) {
        hash ^= static_cast<std::uint64_t>(c);
        hash *= kFnvPrime;
    }
    return hash;
}

std::uint64_t EventFingerprintGenerator::splitmix64(std::uint64_t x) noexcept {
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}

std::string EventFingerprintGenerator::to_hex(std::uint64_t value) {
    static constexpr char kHexDigits[] = "0123456789abcdef";
    std::string out(16, '0');
    for (int i = 15; i >= 0; --i) {
        out[static_cast<std::size_t>(i)] = kHexDigits[value & 0xFU];
        value >>= 4;
    }
    return out;
}

void EventFingerprintGenerator::hash_field(std::uint64_t& state,
                                           std::string_view tag,
                                           std::string_view value) noexcept {
    state = fnv1a_64(tag, state);
    state ^= static_cast<std::uint64_t>(0x1E);
    state *= kFnvPrime;
    state = fnv1a_64(value, state);
    state ^= static_cast<std::uint64_t>(0x1F);
    state *= kFnvPrime;
}

void EventFingerprintGenerator::hash_int64(std::uint64_t& state,
                                           std::string_view tag,
                                           std::int64_t value) noexcept {
    hash_uint64(state, tag, static_cast<std::uint64_t>(value));
}

void EventFingerprintGenerator::hash_uint64(std::uint64_t& state,
                                            std::string_view tag,
                                            std::uint64_t value) noexcept {
    state = fnv1a_64(tag, state);
    state ^= static_cast<std::uint64_t>(0x1E);
    state *= kFnvPrime;
    std::array<char, 8> bytes{};
    for (std::size_t i = 0; i < 8; ++i) {
        bytes[i] = static_cast<char>((value >> (i * 8)) & 0xFFU);
    }
    state = fnv1a_64(std::string_view(bytes.data(), bytes.size()), state);
    state ^= static_cast<std::uint64_t>(0x1F);
    state *= kFnvPrime;
}

std::uint64_t EventFingerprintGenerator::compute(
    const sources::RawMarketRecord& record) const noexcept {
    std::uint64_t state = kFnvOffsetBasis;

    if (config_.include_source_id) {
        hash_field(state, "src", record.source_id);
    }
    if (config_.include_instrument_id) {
        const std::string& inst =
            (config_.prefer_internal_instrument_id && !record.internal_instrument_id.empty())
                ? record.internal_instrument_id
                : record.source_instrument_id;
        hash_field(state, "inst", inst);
    }
    if (config_.include_event_type) {
        hash_field(state, "type", record.raw_event_type);
    }
    if (config_.include_side) {
        hash_field(state, "side", record.raw_side);
    }
    if (config_.include_price) {
        hash_field(state, "px", record.raw_price);
    }
    if (config_.include_quantity) {
        hash_field(state, "qty", record.raw_quantity);
    }
    if (config_.include_order_id) {
        if (record.raw_order_id.has_value()) {
            hash_field(state, "oid", *record.raw_order_id);
        } else {
            hash_field(state, "oid", "");
        }
    }
    if (config_.include_source_timestamp) {
        if (record.source_timestamp.has_value()) {
            hash_int64(state, "ts", *record.source_timestamp);
        } else {
            hash_field(state, "ts", "");
        }
    }
    if (config_.include_source_sequence) {
        if (record.source_sequence.has_value()) {
            hash_uint64(state, "seq", *record.source_sequence);
        } else {
            hash_field(state, "seq", "");
        }
    }
    if (config_.include_source_metadata) {
        hash_field(state, "meta", record.source_metadata);
    }

    return splitmix64(state);
}

std::string EventFingerprintGenerator::compute_hex(
    const sources::RawMarketRecord& record) const {
    return to_hex(compute(record));
}

std::uint64_t EventFingerprintGenerator::compute(
    const SequenceObservation& observation) const noexcept {
    std::uint64_t state = kFnvOffsetBasis;

    if (config_.include_source_id) {
        hash_field(state, "src", observation.source_id);
    }
    if (config_.include_instrument_id) {
        hash_field(state, "inst", observation.instrument_id);
    }
    if (config_.include_event_type) {
        hash_field(state, "type", observation.raw_event_type);
    }
    if (config_.include_source_timestamp) {
        if (observation.exchange_timestamp_ns.has_value()) {
            hash_int64(state, "ts", *observation.exchange_timestamp_ns);
        } else {
            hash_field(state, "ts", "");
        }
    }
    if (config_.include_source_sequence && observation.parsed_sequence.value.has_value()) {
        hash_uint64(state, "seq", *observation.parsed_sequence.value);
    }
    if (!observation.payload_fingerprint.empty()) {
        hash_field(state, "fp", observation.payload_fingerprint);
    }

    return splitmix64(state);
}

std::string EventFingerprintGenerator::compute_hex(
    const SequenceObservation& observation) const {
    return to_hex(compute(observation));
}

} // namespace lob::ingestion::sequence_integrity
