#include "ingestion/event_normalization/modify_order_mapper.hpp"

#include <nlohmann/json.hpp>

#include <optional>
#include <string>
#include <string_view>

#include "ingestion/event_normalization/price_tick_converter.hpp"
#include "ingestion/event_normalization/quantity_unit_converter.hpp"
#include "ingestion/event_normalization/side_normalizer.hpp"

namespace lob::ingestion::event_normalization {

namespace {

constexpr const char* kComponent = "ModifyOrderMapper";

nlohmann::json parse_metadata_object(const std::string& raw_metadata) {
    if (raw_metadata.empty()) {
        return nlohmann::json::object();
    }
    auto parsed = nlohmann::json::parse(raw_metadata, nullptr, false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        return nlohmann::json::object();
    }
    return parsed;
}

std::optional<std::string> get_meta_string(
    const nlohmann::json& meta,
    const std::string& key) {
    if (key.empty() || !meta.contains(key) || meta.at(key).is_null()) {
        return std::nullopt;
    }
    const auto& val = meta.at(key);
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

std::optional<ModificationSemantics> lookup_modification_semantics(
    std::string_view raw_value,
    const MappingProfile& profile) {
    const std::string trimmed = MappingProfile::trim_copy(raw_value);
    if (trimmed.empty()) {
        return std::nullopt;
    }

    const std::string key = profile.make_lookup_key(trimmed);
    if (profile.case_insensitive_matching) {
        for (const auto& [k, v] : profile.modification_semantics_mapping) {
            if (MappingProfile::normalize_key(k, true) == key) {
                return v;
            }
        }
    } else {
        const auto it = profile.modification_semantics_mapping.find(trimmed);
        if (it != profile.modification_semantics_mapping.end()) {
            return it->second;
        }
    }

    const std::string upper = MappingProfile::normalize_key(trimmed, true);
    if (upper == "IN_PLACE" || upper == "INPLACE") {
        return ModificationSemantics::InPlace;
    }
    if (upper == "CANCEL_REPLACE" || upper == "CANCELREPLACE") {
        return ModificationSemantics::CancelReplace;
    }
    if (upper == "PRIORITY_LOSING" || upper == "PRIORITYLOSING") {
        return ModificationSemantics::PriorityLosing;
    }
    if (upper == "PROVIDER_SPECIFIC" || upper == "PROVIDERSPECIFIC") {
        return ModificationSemantics::ProviderSpecific;
    }
    if (upper == "UNKNOWN") {
        return ModificationSemantics::Unknown;
    }
    return std::nullopt;
}

void append_warnings(
    std::vector<NormalizationWarning>& dst,
    const std::vector<NormalizationWarning>& src) {
    dst.insert(dst.end(), src.begin(), src.end());
}

} // namespace

ModifyOrderMappingResult ModifyOrderMapper::map(
    const sources::RawMarketRecord& record,
    const InstrumentReference& instrument,
    const MappingProfile& profile) {
    ModifyOrderMappingResult result;
    const nlohmann::json meta = parse_metadata_object(record.source_metadata);

    // Order ID (required)
    std::string order_id;
    if (record.raw_order_id.has_value()) {
        order_id = MappingProfile::trim_copy(*record.raw_order_id);
    }
    if (order_id.empty()) {
        if (const auto from_meta = get_meta_string(meta, profile.fields.order_id_field);
            from_meta.has_value()) {
            order_id = MappingProfile::trim_copy(*from_meta);
        }
    }
    if (order_id.empty()) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::MISSING_ORDER_ID,
            profile.fields.order_id_field,
            "ModifyOrderEvent requires a non-empty order_id",
            "",
            kComponent
        });
    }
    result.event.order_id = order_id;

    // Optional replacement order_id (preserved if provided by venue)
    if (const auto new_oid = get_meta_string(meta, "new_order_id");
        new_oid.has_value() && !MappingProfile::trim_copy(*new_oid).empty()) {
        result.event.new_order_id = MappingProfile::trim_copy(*new_oid);
    }

    // Side (optional; validated if present)
    std::string raw_side = record.raw_side;
    if (MappingProfile::trim_copy(raw_side).empty()) {
        if (const auto from_meta = get_meta_string(meta, profile.fields.side_field);
            from_meta.has_value()) {
            raw_side = *from_meta;
        }
    }
    if (!MappingProfile::trim_copy(raw_side).empty()) {
        result.event.raw_side = raw_side;
        const auto side_res = SideNormalizer::normalize_order_side(raw_side, profile);
        append_warnings(result.warnings, side_res.warnings);
        if (!side_res.ok || side_res.canonical_side == CanonicalSide::Unknown) {
            if (side_res.error.has_value()) {
                result.errors.push_back(*side_res.error);
            } else {
                result.errors.push_back(NormalizationError{
                    NormalizationErrorCode::INVALID_SIDE,
                    profile.fields.side_field,
                    "Invalid side on ModifyOrderEvent",
                    raw_side,
                    kComponent
                });
            }
        } else {
            result.event.side = side_res.canonical_side;
        }
    }

    // New price (optional; validated if present)
    std::string raw_price = record.raw_price;
    if (MappingProfile::trim_copy(raw_price).empty()) {
        if (const auto from_meta = get_meta_string(meta, profile.fields.price_field);
            from_meta.has_value()) {
            raw_price = *from_meta;
        } else if (const auto from_new = get_meta_string(meta, "new_price");
                   from_new.has_value()) {
            raw_price = *from_new;
        }
    }
    if (!MappingProfile::trim_copy(raw_price).empty()) {
        result.event.raw_price = raw_price;
        const auto price_res = PriceTickConverter::normalize_and_convert(raw_price, instrument, profile);
        append_warnings(result.warnings, price_res.warnings);
        if (!price_res.ok) {
            if (price_res.error.has_value()) {
                result.errors.push_back(*price_res.error);
            } else {
                result.errors.push_back(NormalizationError{
                    NormalizationErrorCode::INVALID_PRICE,
                    profile.fields.price_field,
                    "Failed to convert ModifyOrderEvent price to ticks",
                    raw_price,
                    kComponent
                });
            }
        } else {
            result.event.new_price_ticks = price_res.price_ticks;
        }
    }

    // New quantity (optional; validated if present)
    std::string raw_quantity = record.raw_quantity;
    if (MappingProfile::trim_copy(raw_quantity).empty()) {
        if (const auto from_meta = get_meta_string(meta, profile.fields.quantity_field);
            from_meta.has_value()) {
            raw_quantity = *from_meta;
        } else if (const auto from_new = get_meta_string(meta, "new_quantity");
                   from_new.has_value()) {
            raw_quantity = *from_new;
        }
    }
    if (!MappingProfile::trim_copy(raw_quantity).empty()) {
        result.event.raw_quantity = raw_quantity;
        const auto qty_res = QuantityUnitConverter::convert(
            raw_quantity,
            CanonicalEventType::ModifyOrder,
            instrument,
            profile,
            false);
        append_warnings(result.warnings, qty_res.warnings);
        if (!qty_res.ok) {
            if (qty_res.error.has_value()) {
                result.errors.push_back(*qty_res.error);
            } else {
                result.errors.push_back(NormalizationError{
                    NormalizationErrorCode::INVALID_QUANTITY,
                    profile.fields.quantity_field,
                    "Failed to convert ModifyOrderEvent quantity to units",
                    raw_quantity,
                    kComponent
                });
            }
        } else if (qty_res.quantity_units <= 0) {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED,
                profile.fields.quantity_field,
                "ModifyOrderEvent requires strictly positive new_quantity_units",
                raw_quantity,
                kComponent
            });
        } else {
            result.event.new_quantity_units = qty_res.quantity_units;
        }
    }

    // Previous price (NEVER fabricated; only parsed when explicitly present in source metadata)
    if (const auto prev_price = get_meta_string(meta, profile.fields.previous_price_field);
        prev_price.has_value() && !MappingProfile::trim_copy(*prev_price).empty()) {
        const auto prev_price_res =
            PriceTickConverter::normalize_and_convert(*prev_price, instrument, profile);
        append_warnings(result.warnings, prev_price_res.warnings);
        if (!prev_price_res.ok) {
            if (prev_price_res.error.has_value()) {
                result.errors.push_back(*prev_price_res.error);
            } else {
                result.errors.push_back(NormalizationError{
                    NormalizationErrorCode::INVALID_PRICE,
                    profile.fields.previous_price_field,
                    "Failed to convert ModifyOrderEvent previous_price to ticks",
                    *prev_price,
                    kComponent
                });
            }
        } else {
            result.event.previous_price_ticks = prev_price_res.price_ticks;
        }
    }

    // Previous quantity (NEVER fabricated; only parsed when explicitly present in source metadata)
    if (const auto prev_qty = get_meta_string(meta, profile.fields.previous_quantity_field);
        prev_qty.has_value() && !MappingProfile::trim_copy(*prev_qty).empty()) {
        const auto prev_qty_res = QuantityUnitConverter::convert(
            *prev_qty,
            CanonicalEventType::ModifyOrder,
            instrument,
            profile,
            false);
        append_warnings(result.warnings, prev_qty_res.warnings);
        if (!prev_qty_res.ok) {
            if (prev_qty_res.error.has_value()) {
                result.errors.push_back(*prev_qty_res.error);
            } else {
                result.errors.push_back(NormalizationError{
                    NormalizationErrorCode::INVALID_QUANTITY,
                    profile.fields.previous_quantity_field,
                    "Failed to convert ModifyOrderEvent previous_quantity to units",
                    *prev_qty,
                    kComponent
                });
            }
        } else {
            result.event.previous_quantity_units = prev_qty_res.quantity_units;
        }
    }

    // Modification semantics (preserved from source metadata or profile mapping)
    if (const auto raw_sem = get_meta_string(meta, profile.fields.modify_semantics_field);
        raw_sem.has_value() && !MappingProfile::trim_copy(*raw_sem).empty()) {
        const auto sem = lookup_modification_semantics(*raw_sem, profile);
        if (!sem.has_value()) {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_MODIFICATION_PAYLOAD,
                profile.fields.modify_semantics_field,
                "Unrecognized modification semantics: '" + *raw_sem + "'",
                *raw_sem,
                kComponent
            });
        } else {
            result.event.semantics = *sem;
        }
    } else if (!MappingProfile::trim_copy(record.raw_event_type).empty()) {
        const std::string ev_key = profile.make_lookup_key(record.raw_event_type);
        if (profile.case_insensitive_matching) {
            for (const auto& [k, v] : profile.modification_semantics_mapping) {
                if (MappingProfile::normalize_key(k, true) == ev_key) {
                    result.event.semantics = v;
                    break;
                }
            }
        } else {
            const auto it = profile.modification_semantics_mapping.find(
                MappingProfile::trim_copy(record.raw_event_type));
            if (it != profile.modification_semantics_mapping.end()) {
                result.event.semantics = it->second;
            }
        }
    }

    // Classify ModificationType
    const bool has_price = result.event.new_price_ticks.has_value();
    const bool has_qty = result.event.new_quantity_units.has_value();

    if (has_price && has_qty) {
        if (result.event.previous_price_ticks.has_value() &&
            result.event.previous_quantity_units.has_value()) {
            const bool price_changed = (*result.event.new_price_ticks != *result.event.previous_price_ticks);
            const bool qty_changed = (*result.event.new_quantity_units != *result.event.previous_quantity_units);
            if (price_changed && qty_changed) {
                result.event.modification_type = ModificationType::PriceAndQuantity;
            } else if (price_changed) {
                result.event.modification_type = ModificationType::PriceOnly;
            } else if (qty_changed) {
                result.event.modification_type = ModificationType::QuantityOnly;
            } else {
                result.event.modification_type = ModificationType::Other;
                result.warnings.push_back(NormalizationWarning{
                    "NOOP_MODIFICATION",
                    "modification_type",
                    "ModifyOrderEvent new price and quantity match previous values",
                    "",
                    kComponent
                });
            }
        } else {
            result.event.modification_type = ModificationType::PriceAndQuantity;
        }
    } else if (has_price) {
        result.event.modification_type = ModificationType::PriceOnly;
    } else if (has_qty) {
        result.event.modification_type = ModificationType::QuantityOnly;
    } else if (result.event.new_order_id.has_value()) {
        result.event.modification_type = ModificationType::Other;
    } else if (result.errors.empty()) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::INVALID_MODIFICATION_PAYLOAD,
            "payload",
            "ModifyOrderEvent must specify at least a new price, new quantity, or replacement order_id",
            "",
            kComponent
        });
    }

    result.ok = result.errors.empty();
    return result;
}

} // namespace lob::ingestion::event_normalization
