#include "ingestion/event_normalization/instrument_id_resolver.hpp"

#include <algorithm>
#include <fstream>
#include <set>

namespace lob::ingestion::event_normalization {

namespace {

std::optional<std::string> json_decimal_to_string(const nlohmann::json& val) {
    if (val.is_string()) {
        return val.get<std::string>();
    }
    if (val.is_number_integer()) {
        return std::to_string(val.get<std::int64_t>());
    }
    if (val.is_number_unsigned()) {
        return std::to_string(val.get<std::uint64_t>());
    }
    if (val.is_number_float()) {
        return val.dump();
    }
    return std::nullopt;
}

NormalizationError make_norm_error(
    NormalizationErrorCode code,
    const std::string& raw_value,
    const std::string& message) {
    NormalizationError err;
    err.code = code;
    err.field = "instrument_id";
    err.raw_value = raw_value;
    err.message = message;
    err.component = "InstrumentIdResolver";
    return err;
}

} // namespace

sources::SourceError InstrumentIdResolver::make_config_error(
    const std::string& code,
    const std::string& context,
    const std::string& message) {
    sources::SourceError err;
    err.code = code;
    err.category = sources::ErrorCategory::InstrumentMapping;
    err.severity = sources::ErrorSeverity::ConfigurationIntervention;
    err.context = context;
    err.message = message;
    return err;
}

sources::Result<void> InstrumentIdResolver::load_from_file(const std::string& file_path) {
    std::ifstream ifs(file_path);
    if (!ifs.is_open()) {
        return sources::Result<void>::failure(make_config_error(
            "INSTRUMENT_REFERENCE_FILE_OPEN_FAILED",
            file_path,
            "Failed to open instrument reference file: " + file_path));
    }

    nlohmann::json parsed;
    try {
        ifs >> parsed;
    } catch (const std::exception& ex) {
        return sources::Result<void>::failure(make_config_error(
            "INSTRUMENT_REFERENCE_JSON_PARSE_ERROR",
            file_path,
            std::string("Failed to parse JSON: ") + ex.what()));
    }

    return load_from_json(parsed, file_path);
}

sources::Result<void> InstrumentIdResolver::load_from_json(
    const nlohmann::json& j,
    const std::string& context) {
    if (!j.is_object()) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_INSTRUMENT_REFERENCE",
            context,
            "Root JSON element must be an object"));
    }

    if (!j.contains("instruments") || !j["instruments"].is_array() || j["instruments"].empty()) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_INSTRUMENT_REFERENCE",
            context,
            "Configuration must contain a non-empty 'instruments' array"));
    }

    InstrumentIdResolver staged;
    if (j.contains("catalog_version") && j["catalog_version"].is_string()) {
        staged.catalog_version_ = j["catalog_version"].get<std::string>();
    } else if (j.contains("version") && j["version"].is_string()) {
        staged.catalog_version_ = j["version"].get<std::string>();
    }

    for (std::size_t idx = 0; idx < j["instruments"].size(); ++idx) {
        const auto& item = j["instruments"][idx];
        const std::string item_ctx = context + "[instruments][" + std::to_string(idx) + "]";
        if (!item.is_object()) {
            return sources::Result<void>::failure(make_config_error(
                "INVALID_INSTRUMENT_REFERENCE", item_ctx, "Instrument entry must be an object"));
        }

        InstrumentReference ref;
        if (item.contains("instrument_id") && item["instrument_id"].is_string()) {
            ref.instrument_id = item["instrument_id"].get<std::string>();
        }
        if (item.contains("venue_id") && item["venue_id"].is_string()) {
            ref.venue_id = item["venue_id"].get<std::string>();
        }
        if (item.contains("symbol") && item["symbol"].is_string()) {
            ref.symbol = item["symbol"].get<std::string>();
        }
        if (item.contains("asset_class") && item["asset_class"].is_string()) {
            ref.asset_class = item["asset_class"].get<std::string>();
        }
        if (item.contains("instrument_type") && item["instrument_type"].is_string()) {
            ref.instrument_type = item["instrument_type"].get<std::string>();
        }
        if (item.contains("currency") && item["currency"].is_string()) {
            ref.currency = item["currency"].get<std::string>();
        }
        if (item.contains("tick_size")) {
            auto ts = json_decimal_to_string(item["tick_size"]);
            if (!ts.has_value()) {
                return sources::Result<void>::failure(make_config_error(
                    "INVALID_TICK_SIZE", item_ctx, "Invalid 'tick_size' type"));
            }
            ref.tick_size_str = *ts;
        }
        if (item.contains("quantity_unit") && item["quantity_unit"].is_string()) {
            ref.quantity_unit = item["quantity_unit"].get<std::string>();
        }
        if (item.contains("quantity_scale") && item["quantity_scale"].is_number_unsigned()) {
            ref.quantity_scale = item["quantity_scale"].get<std::uint8_t>();
        }
        if (item.contains("lot_size")) {
            auto ls = json_decimal_to_string(item["lot_size"]);
            if (!ls.has_value()) {
                return sources::Result<void>::failure(make_config_error(
                    "INVALID_LOT_SIZE", item_ctx, "Invalid 'lot_size' type"));
            }
            ref.lot_size_str = *ls;
        }
        if (item.contains("minimum_quantity_increment") && item["minimum_quantity_increment"].is_number_integer()) {
            ref.minimum_quantity_increment = item["minimum_quantity_increment"].get<std::int64_t>();
        }
        if (item.contains("contract_multiplier")) {
            auto cm = json_decimal_to_string(item["contract_multiplier"]);
            if (!cm.has_value()) {
                return sources::Result<void>::failure(make_config_error(
                    "INVALID_INSTRUMENT_REFERENCE", item_ctx, "Invalid 'contract_multiplier' type"));
            }
            ref.contract_multiplier_str = *cm;
        }
        if (item.contains("require_positive_price") && item["require_positive_price"].is_boolean()) {
            ref.require_positive_price = item["require_positive_price"].get<bool>();
        }
        if (item.contains("allow_fractional_quantity") && item["allow_fractional_quantity"].is_boolean()) {
            ref.allow_fractional_quantity = item["allow_fractional_quantity"].get<bool>();
        }
        if (item.contains("expiry") && item["expiry"].is_string()) {
            ref.expiry = item["expiry"].get<std::string>();
        }
        if (item.contains("strike") && item["strike"].is_string()) {
            ref.strike = item["strike"].get<std::string>();
        }
        if (item.contains("valid_from_ns") && item["valid_from_ns"].is_number_integer()) {
            ref.valid_from_ns = item["valid_from_ns"].get<std::int64_t>();
        }
        if (item.contains("valid_to_ns") && item["valid_to_ns"].is_number_integer()) {
            ref.valid_to_ns = item["valid_to_ns"].get<std::int64_t>();
        }
        if (item.contains("metadata_version") && item["metadata_version"].is_string()) {
            ref.metadata_version = item["metadata_version"].get<std::string>();
        }

        const std::string inst_id = ref.instrument_id;
        auto reg = staged.register_instrument(std::move(ref));
        if (!reg.ok()) {
            return reg;
        }

        if (item.contains("aliases") && item["aliases"].is_array()) {
            for (const auto& alias_item : item["aliases"]) {
                if (!alias_item.is_object()) {
                    return sources::Result<void>::failure(make_config_error(
                        "INVALID_INSTRUMENT_REFERENCE", item_ctx, "Inline alias entry must be an object"));
                }
                InstrumentAlias alias;
                alias.instrument_id = inst_id;
                if (alias_item.contains("alias_symbol") && alias_item["alias_symbol"].is_string()) {
                    alias.alias_symbol = alias_item["alias_symbol"].get<std::string>();
                } else if (alias_item.contains("symbol") && alias_item["symbol"].is_string()) {
                    alias.alias_symbol = alias_item["symbol"].get<std::string>();
                }
                if (alias_item.contains("source_id") && alias_item["source_id"].is_string()) {
                    alias.source_id = alias_item["source_id"].get<std::string>();
                }
                if (alias_item.contains("provider_id") && alias_item["provider_id"].is_string()) {
                    alias.provider_id = alias_item["provider_id"].get<std::string>();
                }
                if (alias_item.contains("exchange_id") && alias_item["exchange_id"].is_string()) {
                    alias.exchange_id = alias_item["exchange_id"].get<std::string>();
                }
                if (alias_item.contains("valid_from_ns") && alias_item["valid_from_ns"].is_number_integer()) {
                    alias.valid_from_ns = alias_item["valid_from_ns"].get<std::int64_t>();
                }
                if (alias_item.contains("valid_to_ns") && alias_item["valid_to_ns"].is_number_integer()) {
                    alias.valid_to_ns = alias_item["valid_to_ns"].get<std::int64_t>();
                }
                auto areg = staged.register_alias(std::move(alias));
                if (!areg.ok()) {
                    return areg;
                }
            }
        }
    }

    if (j.contains("aliases") && j["aliases"].is_array()) {
        for (std::size_t idx = 0; idx < j["aliases"].size(); ++idx) {
            const auto& alias_item = j["aliases"][idx];
            const std::string item_ctx = context + "[aliases][" + std::to_string(idx) + "]";
            if (!alias_item.is_object()) {
                return sources::Result<void>::failure(make_config_error(
                    "INVALID_INSTRUMENT_REFERENCE", item_ctx, "Alias entry must be an object"));
            }
            InstrumentAlias alias;
            if (alias_item.contains("alias_symbol") && alias_item["alias_symbol"].is_string()) {
                alias.alias_symbol = alias_item["alias_symbol"].get<std::string>();
            }
            if (alias_item.contains("instrument_id") && alias_item["instrument_id"].is_string()) {
                alias.instrument_id = alias_item["instrument_id"].get<std::string>();
            }
            if (alias_item.contains("source_id") && alias_item["source_id"].is_string()) {
                alias.source_id = alias_item["source_id"].get<std::string>();
            }
            if (alias_item.contains("provider_id") && alias_item["provider_id"].is_string()) {
                alias.provider_id = alias_item["provider_id"].get<std::string>();
            }
            if (alias_item.contains("exchange_id") && alias_item["exchange_id"].is_string()) {
                alias.exchange_id = alias_item["exchange_id"].get<std::string>();
            }
            if (alias_item.contains("valid_from_ns") && alias_item["valid_from_ns"].is_number_integer()) {
                alias.valid_from_ns = alias_item["valid_from_ns"].get<std::int64_t>();
            }
            if (alias_item.contains("valid_to_ns") && alias_item["valid_to_ns"].is_number_integer()) {
                alias.valid_to_ns = alias_item["valid_to_ns"].get<std::int64_t>();
            }
            auto areg = staged.register_alias(std::move(alias));
            if (!areg.ok()) {
                return areg;
            }
        }
    }

    *this = std::move(staged);
    return sources::Result<void>::success();
}

sources::Result<void> InstrumentIdResolver::register_instrument(InstrumentReference ref) {
    if (ref.instrument_id.empty()) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_INSTRUMENT_REFERENCE",
            "InstrumentIdResolver::register_instrument",
            "InstrumentReference 'instrument_id' must not be empty"));
    }
    if (ref.metadata_version.empty()) {
        return sources::Result<void>::failure(make_config_error(
            "METADATA_VERSION_UNAVAILABLE",
            "InstrumentIdResolver::register_instrument",
            "InstrumentReference '" + ref.instrument_id + "' must specify 'metadata_version'"));
    }

    if (!ref.tick_size_str.empty()) {
        auto [parsed, err] = validation::DecimalValue::parse(ref.tick_size_str);
        if (err != validation::DecimalParseError::None || !parsed.has_value() || !parsed->is_positive()) {
            return sources::Result<void>::failure(make_config_error(
                "INVALID_TICK_SIZE",
                "InstrumentIdResolver::register_instrument",
                "Instrument '" + ref.instrument_id + "' has invalid tick_size '" + ref.tick_size_str + "'"));
        }
        ref.tick_size = *parsed;
    } else if (!ref.tick_size.is_positive()) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_TICK_SIZE",
            "InstrumentIdResolver::register_instrument",
            "Instrument '" + ref.instrument_id + "' must have a positive tick_size"));
    }

    if (!ref.lot_size_str.empty()) {
        auto [parsed, err] = validation::DecimalValue::parse(ref.lot_size_str);
        if (err != validation::DecimalParseError::None || !parsed.has_value() || !parsed->is_positive()) {
            return sources::Result<void>::failure(make_config_error(
                "INVALID_LOT_SIZE",
                "InstrumentIdResolver::register_instrument",
                "Instrument '" + ref.instrument_id + "' has invalid lot_size '" + ref.lot_size_str + "'"));
        }
        ref.lot_size = *parsed;
    } else if (!ref.lot_size.is_positive()) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_LOT_SIZE",
            "InstrumentIdResolver::register_instrument",
            "Instrument '" + ref.instrument_id + "' must have a positive lot_size"));
    }

    if (!ref.contract_multiplier_str.empty()) {
        auto [parsed, err] = validation::DecimalValue::parse(ref.contract_multiplier_str);
        if (err != validation::DecimalParseError::None || !parsed.has_value() || !parsed->is_positive()) {
            return sources::Result<void>::failure(make_config_error(
                "INVALID_INSTRUMENT_REFERENCE",
                "InstrumentIdResolver::register_instrument",
                "Instrument '" + ref.instrument_id + "' has invalid contract_multiplier '" +
                    ref.contract_multiplier_str + "'"));
        }
        ref.contract_multiplier = *parsed;
    } else if (!ref.contract_multiplier.is_positive()) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_INSTRUMENT_REFERENCE",
            "InstrumentIdResolver::register_instrument",
            "Instrument '" + ref.instrument_id + "' must have a positive contract_multiplier"));
    }

    if (ref.minimum_quantity_increment <= 0) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_INSTRUMENT_REFERENCE",
            "InstrumentIdResolver::register_instrument",
            "Instrument '" + ref.instrument_id + "' minimum_quantity_increment must be positive"));
    }

    if (ref.valid_from_ns.has_value() && ref.valid_to_ns.has_value() &&
        *ref.valid_from_ns >= *ref.valid_to_ns) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_INSTRUMENT_REFERENCE",
            "InstrumentIdResolver::register_instrument",
            "Instrument '" + ref.instrument_id + "' has valid_from_ns >= valid_to_ns"));
    }

    instruments_by_id_[ref.instrument_id].push_back(std::move(ref));
    return sources::Result<void>::success();
}

sources::Result<void> InstrumentIdResolver::register_alias(InstrumentAlias alias) {
    if (alias.alias_symbol.empty()) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_INSTRUMENT_REFERENCE",
            "InstrumentIdResolver::register_alias",
            "InstrumentAlias 'alias_symbol' must not be empty"));
    }
    if (alias.instrument_id.empty()) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_INSTRUMENT_REFERENCE",
            "InstrumentIdResolver::register_alias",
            "InstrumentAlias 'instrument_id' must not be empty"));
    }
    if (alias.valid_from_ns.has_value() && alias.valid_to_ns.has_value() &&
        *alias.valid_from_ns >= *alias.valid_to_ns) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_INSTRUMENT_REFERENCE",
            "InstrumentIdResolver::register_alias",
            "InstrumentAlias '" + alias.alias_symbol + "' has valid_from_ns >= valid_to_ns"));
    }

    aliases_by_symbol_[alias.alias_symbol].push_back(std::move(alias));
    ++total_aliases_;
    return sources::Result<void>::success();
}

InstrumentResolutionResult InstrumentIdResolver::resolve_version_for_id(
    const std::string& instrument_id,
    const std::optional<std::int64_t>& event_time_ns,
    const std::string& matched_by,
    const std::string& raw_value) const {
    InstrumentResolutionResult res;
    auto it = instruments_by_id_.find(instrument_id);
    if (it == instruments_by_id_.end() || it->second.empty()) {
        res.error = make_norm_error(
            NormalizationErrorCode::UNKNOWN_INSTRUMENT,
            raw_value,
            "No instrument reference found for id '" + instrument_id + "'");
        return res;
    }

    const auto& versions = it->second;
    std::vector<const InstrumentReference*> active;

    if (event_time_ns.has_value()) {
        for (const auto& v : versions) {
            if (v.is_active_at(*event_time_ns)) {
                active.push_back(&v);
            }
        }
        if (active.empty()) {
            res.error = make_norm_error(
                NormalizationErrorCode::EXPIRED_INSTRUMENT,
                raw_value,
                "Instrument '" + instrument_id + "' has no active metadata version at event_time_ns=" +
                    std::to_string(*event_time_ns));
            return res;
        }
        if (active.size() > 1) {
            res.error = make_norm_error(
                NormalizationErrorCode::AMBIGUOUS_INSTRUMENT,
                raw_value,
                "Instrument '" + instrument_id + "' has overlapping metadata versions at event_time_ns=" +
                    std::to_string(*event_time_ns));
            for (const auto* v : active) {
                res.candidate_ids.push_back(v->instrument_id + "@" + v->metadata_version);
            }
            return res;
        }
    } else {
        if (versions.size() == 1) {
            active.push_back(&versions.front());
        } else {
            for (const auto& v : versions) {
                if (!v.valid_to_ns.has_value()) {
                    active.push_back(&v);
                }
            }
            if (active.empty()) {
                res.error = make_norm_error(
                    NormalizationErrorCode::EXPIRED_INSTRUMENT,
                    raw_value,
                    "Instrument '" + instrument_id + "' has no open-ended active version and no event_time_ns was provided");
                return res;
            }
            if (active.size() > 1) {
                res.error = make_norm_error(
                    NormalizationErrorCode::AMBIGUOUS_INSTRUMENT,
                    raw_value,
                    "Instrument '" + instrument_id + "' has multiple versions and no event_time_ns was provided");
                for (const auto* v : active) {
                    res.candidate_ids.push_back(v->instrument_id + "@" + v->metadata_version);
                }
                return res;
            }
        }
    }

    const InstrumentReference& chosen = *active.front();
    if (chosen.metadata_version.empty()) {
        res.error = make_norm_error(
            NormalizationErrorCode::METADATA_VERSION_UNAVAILABLE,
            raw_value,
            "Instrument '" + instrument_id + "' is missing metadata_version");
        return res;
    }

    res.ok = true;
    res.instrument = chosen;
    res.matched_by = matched_by;
    return res;
}

InstrumentResolutionResult InstrumentIdResolver::resolve(
    const InstrumentResolutionQuery& query) const {
    const std::string diag_raw =
        !query.raw_instrument_id.empty() ? query.raw_instrument_id : query.internal_instrument_id;

    // 1. Direct lookup via pre-mapped internal_instrument_id if present and registered.
    if (!query.internal_instrument_id.empty()) {
        if (instruments_by_id_.find(query.internal_instrument_id) != instruments_by_id_.end()) {
            return resolve_version_for_id(
                query.internal_instrument_id, query.event_time_ns, "direct_id", diag_raw);
        }
    }

    // 2. Direct lookup via raw_instrument_id if registered as a canonical instrument_id.
    if (!query.raw_instrument_id.empty()) {
        if (instruments_by_id_.find(query.raw_instrument_id) != instruments_by_id_.end()) {
            return resolve_version_for_id(
                query.raw_instrument_id, query.event_time_ns, "direct_id", diag_raw);
        }
    }

    // 3. Alias lookup (qualified and unqualified) on raw_instrument_id (or internal_instrument_id fallback).
    const std::string lookup_symbol =
        !query.raw_instrument_id.empty() ? query.raw_instrument_id : query.internal_instrument_id;

    if (lookup_symbol.empty()) {
        InstrumentResolutionResult res;
        res.error = make_norm_error(
            NormalizationErrorCode::UNKNOWN_INSTRUMENT,
            "",
            "Empty instrument identifier in resolution query");
        return res;
    }

    auto ait = aliases_by_symbol_.find(lookup_symbol);
    if (ait == aliases_by_symbol_.end() || ait->second.empty()) {
        InstrumentResolutionResult res;
        res.error = make_norm_error(
            NormalizationErrorCode::UNKNOWN_INSTRUMENT,
            lookup_symbol,
            "Unknown instrument identifier '" + lookup_symbol + "'");
        return res;
    }

    int best_specificity = -1;
    std::set<std::string> best_targets;
    bool saw_inactive_match = false;

    for (const auto& alias : ait->second) {
        if (!alias.source_id.empty() && alias.source_id != query.source_id) {
            continue;
        }
        if (!alias.provider_id.empty() && alias.provider_id != query.provider_id) {
            continue;
        }
        if (!alias.exchange_id.empty() && alias.exchange_id != query.exchange_id) {
            continue;
        }

        if (query.event_time_ns.has_value() && !alias.is_active_at(*query.event_time_ns)) {
            saw_inactive_match = true;
            continue;
        }

        int specificity = 0;
        if (!alias.source_id.empty()) ++specificity;
        if (!alias.provider_id.empty()) ++specificity;
        if (!alias.exchange_id.empty()) ++specificity;

        if (specificity > best_specificity) {
            best_specificity = specificity;
            best_targets.clear();
            best_targets.insert(alias.instrument_id);
        } else if (specificity == best_specificity) {
            best_targets.insert(alias.instrument_id);
        }
    }

    if (best_targets.empty()) {
        InstrumentResolutionResult res;
        if (saw_inactive_match) {
            res.error = make_norm_error(
                NormalizationErrorCode::EXPIRED_INSTRUMENT,
                lookup_symbol,
                "Alias '" + lookup_symbol + "' is expired or not active at event_time_ns");
        } else {
            res.error = make_norm_error(
                NormalizationErrorCode::UNKNOWN_INSTRUMENT,
                lookup_symbol,
                "No matching alias for '" + lookup_symbol + "' in source/provider/exchange scope");
        }
        return res;
    }

    if (best_targets.size() > 1) {
        InstrumentResolutionResult res;
        res.candidate_ids.assign(best_targets.begin(), best_targets.end());
        res.error = make_norm_error(
            NormalizationErrorCode::AMBIGUOUS_INSTRUMENT,
            lookup_symbol,
            "Ambiguous instrument alias '" + lookup_symbol + "' matches " +
                std::to_string(best_targets.size()) + " instruments");
        return res;
    }

    const std::string& resolved_id = *best_targets.begin();
    const std::string matched_by = best_specificity > 0 ? "qualified_alias" : "unqualified_alias";
    return resolve_version_for_id(resolved_id, query.event_time_ns, matched_by, lookup_symbol);
}

void InstrumentIdResolver::clear() {
    instruments_by_id_.clear();
    aliases_by_symbol_.clear();
    total_aliases_ = 0;
}

} // namespace lob::ingestion::event_normalization
