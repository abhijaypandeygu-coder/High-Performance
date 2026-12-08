#include "ingestion/sources/mapping/instrument_mapper.hpp"

#include <chrono>
#include <fstream>
#include <unordered_set>

namespace lob::ingestion::sources {

namespace {

std::int64_t now_epoch_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

MappingStatus parse_mapping_status(const std::string& s) {
    if (s == "suspended") return MappingStatus::Suspended;
    if (s == "inactive") return MappingStatus::Inactive;
    return MappingStatus::Active;
}

SourceError make_mapping_error(std::string code,
                               ErrorSeverity severity,
                               const std::string& context,
                               std::string message) {
    return SourceError{
        std::move(code),
        ErrorCategory::InstrumentMapping,
        severity,
        "",
        context,
        std::nullopt,
        std::nullopt,
        std::move(message)
    };
}

} // namespace

std::string InstrumentMapper::make_key(const std::string& scope, const std::string& source_symbol) {
    return scope + "::" + source_symbol;
}

Result<void> InstrumentMapper::load_from_file(const std::string& file_path) {
    std::ifstream ifs(file_path);
    if (!ifs.is_open()) {
        return Result<void>::failure(make_mapping_error(
            "MAPPING_FILE_NOT_FOUND",
            ErrorSeverity::ConfigurationIntervention,
            file_path,
            "Unable to open instrument mapping file: " + file_path));
    }

    nlohmann::json j;
    try {
        ifs >> j;
    } catch (const nlohmann::json::exception& ex) {
        return Result<void>::failure(make_mapping_error(
            "MAPPING_JSON_PARSE_ERROR",
            ErrorSeverity::ConfigurationIntervention,
            file_path,
            std::string("Failed to parse instrument mapping JSON: ") + ex.what()));
    }

    return load_from_json(j, file_path);
}

Result<void> InstrumentMapper::load_from_json(const nlohmann::json& j, const std::string& context) {
    if (!j.is_object() || !j.contains("mappings") || !j["mappings"].is_array()) {
        return Result<void>::failure(make_mapping_error(
            "MAPPING_INVALID_SCHEMA",
            ErrorSeverity::ConfigurationIntervention,
            context,
            "Instrument mapping JSON must contain a 'mappings' array"));
    }

    std::string new_version = j.value("version", std::string{"1.0"});
    std::vector<InstrumentMappingEntry> new_entries;
    std::unordered_map<std::string, std::size_t> new_by_source;
    std::unordered_map<std::string, std::size_t> new_by_provider;
    std::unordered_map<std::string, std::vector<std::size_t>> new_by_symbol;
    std::unordered_map<std::string, std::string> internal_id_to_symbol;

    for (const auto& item : j["mappings"]) {
        if (!item.is_object()) {
            return Result<void>::failure(make_mapping_error(
                "MAPPING_INVALID_ENTRY",
                ErrorSeverity::ConfigurationIntervention,
                context,
                "Each mapping entry must be a JSON object"));
        }

        InstrumentMappingEntry entry;
        entry.internal_instrument_id = item.value("internal_instrument_id", std::string{});
        entry.internal_symbol = item.value("internal_symbol", std::string{});
        entry.source_identifier = item.value("source_identifier", std::string{});
        entry.provider_identifier = item.value("provider_identifier", std::string{});
        entry.exchange = item.value("exchange", std::string{});
        entry.asset_class = item.value("asset_class", std::string{});
        entry.currency = item.value("currency", std::string{});
        entry.status = parse_mapping_status(item.value("status", std::string{"active"}));

        if (item.contains("tick_size") && item["tick_size"].is_number()) {
            entry.tick_size = item["tick_size"].get<double>();
        }
        if (item.contains("lot_size") && item["lot_size"].is_number_integer()) {
            entry.lot_size = item["lot_size"].get<std::int64_t>();
        }

        const std::string source_symbol = item.value("source_symbol", std::string{});
        if (entry.internal_instrument_id.empty() || entry.internal_symbol.empty() || source_symbol.empty()) {
            return Result<void>::failure(make_mapping_error(
                "MAPPING_MISSING_REQUIRED_ATTR",
                ErrorSeverity::ConfigurationIntervention,
                context,
                "Mapping entry requires 'internal_instrument_id', 'internal_symbol', and 'source_symbol'"));
        }

        // Validate consistent internal_instrument_id -> internal_symbol
        auto id_it = internal_id_to_symbol.find(entry.internal_instrument_id);
        if (id_it != internal_id_to_symbol.end() && id_it->second != entry.internal_symbol) {
            return Result<void>::failure(make_mapping_error(
                "MAPPING_CONFLICTING_INTERNAL_ID",
                ErrorSeverity::ConfigurationIntervention,
                context,
                "Duplicate internal_instrument_id '" + entry.internal_instrument_id +
                    "' mapped to conflicting internal symbols"));
        }
        internal_id_to_symbol[entry.internal_instrument_id] = entry.internal_symbol;

        const std::size_t idx = new_entries.size();

        if (!entry.source_identifier.empty()) {
            const std::string key = make_key(entry.source_identifier, source_symbol);
            auto [it, inserted] = new_by_source.emplace(key, idx);
            if (!inserted) {
                if (new_entries[it->second].internal_instrument_id == entry.internal_instrument_id) {
                    return Result<void>::failure(make_mapping_error(
                        "MAPPING_DUPLICATE_ENTRY",
                        ErrorSeverity::ConfigurationIntervention,
                        context,
                        "Duplicate mapping for source '" + entry.source_identifier + "' symbol '" + source_symbol + "'"));
                }
                return Result<void>::failure(make_mapping_error(
                    "MAPPING_CONFLICTING_SOURCE",
                    ErrorSeverity::ConfigurationIntervention,
                    context,
                    "Conflicting mapping for source '" + entry.source_identifier + "' symbol '" + source_symbol + "'"));
            }
        }

        if (!entry.provider_identifier.empty()) {
            const std::string key = make_key(entry.provider_identifier, source_symbol);
            auto [it, inserted] = new_by_provider.emplace(key, idx);
            if (!inserted) {
                if (new_entries[it->second].internal_instrument_id != entry.internal_instrument_id) {
                    return Result<void>::failure(make_mapping_error(
                        "MAPPING_CONFLICTING_PROVIDER",
                        ErrorSeverity::ConfigurationIntervention,
                        context,
                        "Conflicting mapping for provider '" + entry.provider_identifier + "' symbol '" + source_symbol + "'"));
                }
            }
        }

        new_by_symbol[source_symbol].push_back(idx);
        new_entries.push_back(std::move(entry));
    }

    config_version_ = std::move(new_version);
    entries_ = std::move(new_entries);
    by_source_key_ = std::move(new_by_source);
    by_provider_key_ = std::move(new_by_provider);
    by_symbol_fallback_ = std::move(new_by_symbol);
    return Result<void>::success();
}

Result<void> InstrumentMapper::reload_from_file(const std::string& file_path) {
    InstrumentMapper candidate;
    auto res = candidate.load_from_file(file_path);
    if (!res.ok()) {
        return res;
    }
    config_version_ = std::move(candidate.config_version_);
    entries_ = std::move(candidate.entries_);
    by_source_key_ = std::move(candidate.by_source_key_);
    by_provider_key_ = std::move(candidate.by_provider_key_);
    by_symbol_fallback_ = std::move(candidate.by_symbol_fallback_);
    return Result<void>::success();
}

Result<MappingResolution> InstrumentMapper::resolve(
    const std::string& source_id,
    const std::string& provider_id,
    const std::string& source_symbol) const {
    const std::int64_t ts = now_epoch_ns();
    std::optional<std::size_t> matched_idx;

    if (!source_id.empty()) {
        auto it = by_source_key_.find(make_key(source_id, source_symbol));
        if (it != by_source_key_.end()) {
            matched_idx = it->second;
        }
    }

    if (!matched_idx.has_value() && !provider_id.empty()) {
        auto it = by_provider_key_.find(make_key(provider_id, source_symbol));
        if (it != by_provider_key_.end()) {
            matched_idx = it->second;
        }
    }

    if (!matched_idx.has_value()) {
        auto it = by_symbol_fallback_.find(source_symbol);
        if (it != by_symbol_fallback_.end()) {
            std::unordered_set<std::string> distinct_internal_ids;
            for (std::size_t idx : it->second) {
                distinct_internal_ids.insert(entries_[idx].internal_instrument_id);
            }
            if (distinct_internal_ids.size() > 1) {
                ambiguous_count_++;
                return Result<MappingResolution>::failure(make_mapping_error(
                    "MAPPING_AMBIGUOUS_SYMBOL",
                    ErrorSeverity::RecoverableRecord,
                    source_id,
                    "Ambiguous source symbol '" + source_symbol + "' maps to multiple internal instruments"));
            }
            if (it->second.size() == 1 &&
                entries_[it->second[0]].source_identifier.empty() &&
                entries_[it->second[0]].provider_identifier.empty()) {
                matched_idx = it->second[0];
            }
        }
    }

    if (!matched_idx.has_value()) {
        unknown_count_++;
        return Result<MappingResolution>::failure(make_mapping_error(
            "MAPPING_UNKNOWN_INSTRUMENT",
            ErrorSeverity::RecoverableRecord,
            source_id,
            "Unknown instrument symbol '" + source_symbol + "' for source '" + source_id + "'"));
    }

    const auto& entry = entries_[*matched_idx];
    if (entry.status != MappingStatus::Active) {
        return Result<MappingResolution>::failure(make_mapping_error(
            "MAPPING_INACTIVE_INSTRUMENT",
            ErrorSeverity::RecoverableRecord,
            source_id,
            "Instrument mapping is inactive/suspended for '" + source_symbol + "'"));
    }

    resolved_count_++;
    MappingAuditRecord audit{
        source_symbol,
        entry.internal_instrument_id,
        config_version_,
        ts,
        ResolutionStatus::Resolved
    };
    return Result<MappingResolution>::success(MappingResolution{entry, std::move(audit)});
}

} // namespace lob::ingestion::sources
