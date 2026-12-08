#include "ingestion/sequence_integrity/sequence_scope_resolver.hpp"

#include <nlohmann/json.hpp>

namespace lob::ingestion::sequence_integrity {

namespace {

std::unordered_map<std::string, std::string> extract_metadata_map(
    const std::string& raw_metadata) {
    std::unordered_map<std::string, std::string> result;
    if (raw_metadata.empty()) {
        return result;
    }

    try {
        const auto j = nlohmann::json::parse(raw_metadata);
        if (j.is_object()) {
            for (const auto& [k, v] : j.items()) {
                if (v.is_string()) {
                    result.emplace(k, v.get<std::string>());
                } else if (v.is_number_integer()) {
                    result.emplace(k, std::to_string(v.get<std::int64_t>()));
                } else if (v.is_number_unsigned()) {
                    result.emplace(k, std::to_string(v.get<std::uint64_t>()));
                } else if (v.is_boolean()) {
                    result.emplace(k, v.get<bool>() ? "true" : "false");
                }
            }
        }
    } catch (const std::exception&) {
        // Fallback: parse simple semicolon-delimited key=value pairs
        std::size_t start = 0;
        while (start < raw_metadata.size()) {
            std::size_t sep = raw_metadata.find(';', start);
            if (sep == std::string::npos) {
                sep = raw_metadata.size();
            }
            std::string token = raw_metadata.substr(start, sep - start);
            std::size_t eq = token.find('=');
            if (eq != std::string::npos && eq > 0) {
                result.emplace(token.substr(0, eq), token.substr(eq + 1));
            }
            start = sep + 1;
        }
    }

    return result;
}

std::string lookup_field(
    const std::string& field_name,
    const std::unordered_map<std::string, std::string>& primary,
    const std::unordered_map<std::string, std::string>& secondary) {
    if (auto it = primary.find(field_name); it != primary.end() && !it->second.empty()) {
        return it->second;
    }
    if (auto it = secondary.find(field_name); it != secondary.end() && !it->second.empty()) {
        return it->second;
    }
    return {};
}

sources::SourceError make_scope_error(
    const std::string& source_id,
    SequenceScopeDimension dim,
    const std::string& detail) {
    sources::SourceError err;
    err.code = "SEQ_SCOPE_MISSING_DIMENSION";
    err.category = sources::ErrorCategory::Schema;
    err.severity = sources::ErrorSeverity::RecoverableRecord;
    err.source_id = source_id;
    err.context = "sequence_scope_resolver";
    err.message = "Missing required sequence scope dimension '" + to_string(dim) + "': " + detail;
    return err;
}

} // namespace

sources::Result<SequenceScopeKey> SequenceScopeResolver::resolve(
    const sources::RawMarketRecord& record,
    const SequencePolicy& policy) const {
    static const std::unordered_map<std::string, std::string> empty_extra;
    return resolve(record, empty_extra, policy);
}

sources::Result<SequenceScopeKey> SequenceScopeResolver::resolve(
    const sources::RawMarketRecord& record,
    const std::unordered_map<std::string, std::string>& extra_metadata,
    const SequencePolicy& policy) const {
    const auto record_meta = extract_metadata_map(record.source_metadata);
    SequenceScopeKey key;

    for (SequenceScopeDimension dim : policy.scope_dimensions) {
        switch (dim) {
            case SequenceScopeDimension::Source: {
                if (record.source_id.empty()) {
                    return sources::Result<SequenceScopeKey>::failure(
                        make_scope_error(record.source_id, dim, "record.source_id is empty"));
                }
                key.source_id = record.source_id;
                break;
            }
            case SequenceScopeDimension::Instrument: {
                std::string inst;
                if (policy.prefer_internal_instrument_id) {
                    inst = !record.internal_instrument_id.empty()
                               ? record.internal_instrument_id
                               : record.source_instrument_id;
                } else {
                    inst = !record.source_instrument_id.empty()
                               ? record.source_instrument_id
                               : record.internal_instrument_id;
                }
                if (inst.empty()) {
                    return sources::Result<SequenceScopeKey>::failure(
                        make_scope_error(record.source_id, dim, "instrument_id is empty"));
                }
                key.instrument_id = std::move(inst);
                break;
            }
            case SequenceScopeDimension::Venue: {
                std::string venue = lookup_field(policy.venue_metadata_field, extra_metadata, record_meta);
                if (venue.empty()) {
                    return sources::Result<SequenceScopeKey>::failure(
                        make_scope_error(record.source_id, dim, "metadata field '" + policy.venue_metadata_field + "' not found"));
                }
                key.venue_id = std::move(venue);
                break;
            }
            case SequenceScopeDimension::Channel: {
                std::string chan = lookup_field(policy.channel_metadata_field, extra_metadata, record_meta);
                if (chan.empty()) {
                    return sources::Result<SequenceScopeKey>::failure(
                        make_scope_error(record.source_id, dim, "metadata field '" + policy.channel_metadata_field + "' not found"));
                }
                key.channel_id = std::move(chan);
                break;
            }
            case SequenceScopeDimension::Session: {
                std::string sess = lookup_field(policy.session_metadata_field, extra_metadata, record_meta);
                if (sess.empty()) {
                    return sources::Result<SequenceScopeKey>::failure(
                        make_scope_error(record.source_id, dim, "metadata field '" + policy.session_metadata_field + "' not found"));
                }
                key.session_id = std::move(sess);
                break;
            }
            case SequenceScopeDimension::Partition: {
                std::string part = lookup_field(policy.partition_metadata_field, extra_metadata, record_meta);
                if (part.empty()) {
                    return sources::Result<SequenceScopeKey>::failure(
                        make_scope_error(record.source_id, dim, "metadata field '" + policy.partition_metadata_field + "' not found"));
                }
                key.partition_id = std::move(part);
                break;
            }
        }
    }

    return sources::Result<SequenceScopeKey>::success(std::move(key));
}

} // namespace lob::ingestion::sequence_integrity
