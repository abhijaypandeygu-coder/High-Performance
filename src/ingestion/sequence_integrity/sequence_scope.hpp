#pragma once

#include <cstddef>
#include <functional>
#include <string>
#include <vector>

namespace lob::ingestion::sequence_integrity {

enum class SequenceScopeDimension {
    Source,
    Venue,
    Channel,
    Instrument,
    Session,
    Partition
};

inline std::string to_string(SequenceScopeDimension dim) {
    switch (dim) {
        case SequenceScopeDimension::Source: return "source";
        case SequenceScopeDimension::Venue: return "venue";
        case SequenceScopeDimension::Channel: return "channel";
        case SequenceScopeDimension::Instrument: return "instrument";
        case SequenceScopeDimension::Session: return "session";
        case SequenceScopeDimension::Partition: return "partition";
    }
    return "unknown";
}

struct SequenceScopeKey {
    std::string source_id;
    std::string venue_id;
    std::string channel_id;
    std::string instrument_id;
    std::string session_id;
    std::string partition_id;

    [[nodiscard]] std::string canonical_id() const {
        std::string result;
        result.reserve(128);
        auto append_part = [&result](const char* prefix, const std::string& value) {
            if (value.empty()) {
                return;
            }
            if (!result.empty()) {
                result.push_back('|');
            }
            result.append(prefix);
            result.push_back('=');
            result.append(value);
        };

        append_part("src", source_id);
        append_part("venue", venue_id);
        append_part("chan", channel_id);
        append_part("inst", instrument_id);
        append_part("sess", session_id);
        append_part("part", partition_id);

        if (result.empty()) {
            return "global";
        }
        return result;
    }

    [[nodiscard]] bool empty() const noexcept {
        return source_id.empty() &&
               venue_id.empty() &&
               channel_id.empty() &&
               instrument_id.empty() &&
               session_id.empty() &&
               partition_id.empty();
    }

    bool operator==(const SequenceScopeKey& other) const noexcept {
        return source_id == other.source_id &&
               venue_id == other.venue_id &&
               channel_id == other.channel_id &&
               instrument_id == other.instrument_id &&
               session_id == other.session_id &&
               partition_id == other.partition_id;
    }

    bool operator!=(const SequenceScopeKey& other) const noexcept {
        return !(*this == other);
    }

    bool operator<(const SequenceScopeKey& other) const noexcept {
        return canonical_id() < other.canonical_id();
    }
};

} // namespace lob::ingestion::sequence_integrity

namespace std {

template <>
struct hash<lob::ingestion::sequence_integrity::SequenceScopeKey> {
    std::size_t operator()(
        const lob::ingestion::sequence_integrity::SequenceScopeKey& key) const noexcept {
        return std::hash<std::string>{}(key.canonical_id());
    }
};

} // namespace std
