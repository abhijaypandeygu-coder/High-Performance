#include "ingestion/event_normalization/cancel_order_mapper.hpp"

#include <nlohmann/json.hpp>

#include <optional>
#include <string>

#include "ingestion/event_normalization/price_tick_converter.hpp"
#include "ingestion/event_normalization/quantity_unit_converter.hpp"
#include "ingestion/event_normalization/side_normalizer.hpp"

namespace lob::ingestion::event_normalization {

namespace {

constexpr const char* kComponent = "CancelOrderMapper";

nlohmann::json parse_metadata_object(const std::string& metadata_json) {
    if (metadata_json.empty()) {
        return nlohmann::json::object();
    }
    auto parsed = nlohmann::json::parse(metadata_json, nullptr, false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        return nlohmann::json::object();
    }
    return parsed;
}

std::optional<std::string> read_meta_string(
    const nlohmann::json& meta,
    const std::string& key) {
    if (key.empty() || !meta.contains(key) || meta[key].is_null()) {
        return std::nullopt;
    }
    const auto& val = meta[key];
    if (val.is_string()) {
        const std::string trimmed = MappingProfile::trim_copy(val.get<std::string>());
        if (!trimmed.empty()) {
            return trimmed;
        }
        return std::nullopt;
    }
    if (val.is_number_integer() || val.is_number_unsigned() || val.is_number_float()) {
        return val.dump();
    }
    return std::nullopt;
}

bool read_meta_bool(
    const nlohmann::json& meta,
    const std::string& key,
    bool default_val = false) {
    if (key.empty() || !meta.contains(key) || meta[key].is_null()) {
        return default_val;
    }
    const auto& val = meta[key];
    if (val.is_boolean()) {
        return val.get<bool>();
    }
    if (val.is_string()) {
        const std::string upper = MappingProfile::normalize_key(val.get<std::string>(), true);
        if (upper == "TRUE" || upper == "1" || upper == "YES") {
            return true;
        }
        if (upper == "FALSE" || upper == "0" || upper == "NO") {
            return false;
        }
    }
    return default_val;
}

std::optional<CancellationSemantics> lookup_cancel_semantics(
    std::string_view raw,
    const MappingProfile& profile) {
    const std::string trimmed = MappingProfile::trim_copy(raw);
    if (trimmed.empty()) {
        return std::nullopt;
    }
    const std::string key = profile.make_lookup_key(trimmed);
    if (profile.case_insensitive_matching) {
        for (const auto& [k, v] : profile.cancellation_semantics_mapping) {
            if (MappingProfile::normalize_key(k, true) == key) {
                return v;
            }
        }
    } else {
        const auto it = profile.cancellation_semantics_mapping.find(key);
        if (it != profile.cancellation_semantics_mapping.end()) {
            return it->second;
        }
    }

    const std::string upper = MappingProfile::normalize_key(trimmed, true);
    if (upper == "FULL") {
        return CancellationSemantics::Full;
    }
    if (upper == "PARTIAL") {
        return CancellationSemantics::Partial;
    }
    if (upper == "LEVEL_REDUCTION" || upper == "LEVELREDUCTION") {
        return CancellationSemantics::LevelReduction;
    }
    if (upper == "UNKNOWN") {
        return CancellationSemantics::Unknown;
    }
    return std::nullopt;
}

void append_warnings(
    std::vector<NormalizationWarning>& dst,
    const std::vector<NormalizationWarning>& src) {
    dst.insert(dst.end(), src.begin(), src.end());
}

} // namespace

CancelOrderMappingResult CancelOrderMapper::map(
    const sources::RawMarketRecord& record,
    const InstrumentReference& instrument,
    const MappingProfile& profile) {
    CancelOrderMappingResult result;
    const nlohmann::json meta = parse_metadata_object(record.source_metadata);

    // Resolve optional remaining_quantity first (used to validate/distinguish Full vs Partial)
    std::optional<std::int64_t> remaining_qty;
    const auto raw_remaining = read_meta_string(meta, profile.fields.remaining_quantity_field);

    // Resolve cancellation semantics
    CancellationSemantics semantics = CancellationSemantics::Unknown;
    bool semantics_explicit = false;
    if (const auto raw_sem = read_meta_string(meta, profile.fields.cancel_semantics_field);
        raw_sem.has_value()) {
        semantics_explicit = true;
        if (const auto mapped = lookup_cancel_semantics(*raw_sem, profile); mapped.has_value()) {
            semantics = *mapped;
        } else {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_CANCELLATION_SEMANTICS,
                "cancel_semantics",
                "Unrecognized cancellation semantics '" + *raw_sem + "'",
                *raw_sem,
                kComponent
            });
        }
    } else {
        // Check if raw_event_type itself is in profile.cancellation_semantics_mapping
        const std::string evt_key = profile.make_lookup_key(record.raw_event_type);
        bool matched_evt = false;
        if (profile.case_insensitive_matching) {
            for (const auto& [k, v] : profile.cancellation_semantics_mapping) {
                if (MappingProfile::normalize_key(k, true) == evt_key) {
                    semantics = v;
                    matched_evt = true;
                    break;
                }
            }
        } else {
            const auto it = profile.cancellation_semantics_mapping.find(evt_key);
            if (it != profile.cancellation_semantics_mapping.end()) {
                semantics = it->second;
                matched_evt = true;
            }
        }

        if (!matched_evt) {
            if (read_meta_bool(meta, "is_aggregate", false) ||
                read_meta_bool(meta, "level_reduction", false)) {
                semantics = CancellationSemantics::LevelReduction;
            }
        }
    }

    const bool is_level_reduction = (semantics == CancellationSemantics::LevelReduction);

    // Convert remaining quantity if provided
    if (raw_remaining.has_value()) {
        const QuantityUnitResult rem_res = QuantityUnitConverter::convert(
            *raw_remaining, CanonicalEventType::CancelOrder, instrument, profile, is_level_reduction);
        append_warnings(result.warnings, rem_res.warnings);
        if (!rem_res.ok) {
            if (rem_res.error.has_value()) {
                result.errors.push_back(*rem_res.error);
            } else {
                result.errors.push_back(NormalizationError{
                    NormalizationErrorCode::INVALID_QUANTITY,
                    "remaining_quantity",
                    "Failed to convert remaining_quantity on cancel",
                    *raw_remaining,
                    kComponent
                });
            }
        } else {
            remaining_qty = rem_res.quantity_units;
            if (!semantics_explicit && semantics == CancellationSemantics::Unknown) {
                semantics = (*remaining_qty > 0)
                    ? CancellationSemantics::Partial
                    : CancellationSemantics::Full;
            }
        }
    }

    // Resolve order_id
    std::optional<std::string> order_id;
    if (record.raw_order_id.has_value()) {
        const std::string trimmed = MappingProfile::trim_copy(*record.raw_order_id);
        if (!trimmed.empty()) {
            order_id = trimmed;
        }
    }
    if (!order_id.has_value()) {
        if (const auto from_meta = read_meta_string(meta, profile.fields.order_id_field);
            from_meta.has_value()) {
            order_id = *from_meta;
        } else if (const auto fallback = read_meta_string(meta, "order_id");
                   fallback.has_value()) {
            order_id = *fallback;
        }
    }

    // Individual-order cancels require order_id; LevelReduction does not
    if (!is_level_reduction && !order_id.has_value()) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::MISSING_ORDER_ID,
            "order_id",
            "Individual CancelOrderEvent requires a non-empty order_id",
            "",
            kComponent
        });
    }

    // Resolve side (required for LevelReduction; optional for individual cancel, validated if present)
    std::string raw_side = record.raw_side;
    if (MappingProfile::trim_copy(raw_side).empty()) {
        if (const auto from_meta = read_meta_string(meta, profile.fields.side_field);
            from_meta.has_value()) {
            raw_side = *from_meta;
        }
    }
    CanonicalSide canonical_side = CanonicalSide::Unknown;
    if (!MappingProfile::trim_copy(raw_side).empty()) {
        const SideContext side_ctx = is_level_reduction ? SideContext::BookSide : SideContext::OrderSide;
        const NormalizedSideResult side_res = SideNormalizer::normalize(raw_side, side_ctx, profile);
        append_warnings(result.warnings, side_res.warnings);
        if (!side_res.ok || side_res.canonical_side == CanonicalSide::Unknown) {
            if (side_res.error.has_value()) {
                result.errors.push_back(*side_res.error);
            } else {
                result.errors.push_back(NormalizationError{
                    NormalizationErrorCode::INVALID_SIDE,
                    "side",
                    "Invalid side on CancelOrderEvent",
                    raw_side,
                    kComponent
                });
            }
        } else {
            canonical_side = side_res.canonical_side;
        }
    } else if (is_level_reduction) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::MISSING_SIDE,
            "side",
            "LevelReduction cancel requires a valid book side",
            "",
            kComponent
        });
    }

    // Resolve price (required for LevelReduction; optional for individual cancel)
    std::string raw_price = record.raw_price;
    if (MappingProfile::trim_copy(raw_price).empty()) {
        if (const auto from_meta = read_meta_string(meta, profile.fields.price_field);
            from_meta.has_value()) {
            raw_price = *from_meta;
        }
    }
    std::optional<std::int64_t> price_ticks;
    if (!MappingProfile::trim_copy(raw_price).empty()) {
        const PriceTickResult price_res =
            PriceTickConverter::normalize_and_convert(raw_price, instrument, profile);
        append_warnings(result.warnings, price_res.warnings);
        if (!price_res.ok) {
            if (price_res.error.has_value()) {
                result.errors.push_back(*price_res.error);
            } else {
                result.errors.push_back(NormalizationError{
                    NormalizationErrorCode::INVALID_PRICE,
                    "price",
                    "Failed to convert CancelOrder price to ticks",
                    raw_price,
                    kComponent
                });
            }
        } else {
            price_ticks = price_res.price_ticks;
        }
    } else if (is_level_reduction) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::MISSING_PRICE,
            "price",
            "LevelReduction cancel requires a valid price",
            "",
            kComponent
        });
    }

    // Resolve canceled quantity
    std::string raw_quantity = record.raw_quantity;
    if (MappingProfile::trim_copy(raw_quantity).empty()) {
        if (const auto from_meta = read_meta_string(meta, profile.fields.quantity_field);
            from_meta.has_value()) {
            raw_quantity = *from_meta;
        }
    }
    std::optional<std::int64_t> canceled_qty;
    if (!MappingProfile::trim_copy(raw_quantity).empty()) {
        const QuantityUnitResult qty_res = QuantityUnitConverter::convert(
            raw_quantity, CanonicalEventType::CancelOrder, instrument, profile, is_level_reduction);
        append_warnings(result.warnings, qty_res.warnings);
        if (!qty_res.ok) {
            if (qty_res.error.has_value()) {
                result.errors.push_back(*qty_res.error);
            } else {
                result.errors.push_back(NormalizationError{
                    NormalizationErrorCode::INVALID_QUANTITY,
                    "quantity",
                    "Failed to convert CancelOrder quantity to units",
                    raw_quantity,
                    kComponent
                });
            }
        } else {
            canceled_qty = qty_res.quantity_units;
        }
    } else if (is_level_reduction) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::MISSING_QUANTITY,
            "quantity",
            "LevelReduction cancel requires a reduction quantity",
            "",
            kComponent
        });
    }

    // Semantic consistency checks
    if (semantics == CancellationSemantics::Full &&
        remaining_qty.has_value() && *remaining_qty > 0) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::INVALID_CANCELLATION_SEMANTICS,
            "remaining_quantity",
            "Full cancellation cannot have positive remaining_quantity_units",
            raw_remaining.value_or(""),
            kComponent
        });
    }

    if (semantics == CancellationSemantics::Partial) {
        if (!canceled_qty.has_value() && !remaining_qty.has_value()) {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_CANCELLATION_SEMANTICS,
                "quantity",
                "Partial cancellation requires either canceled_quantity_units or remaining_quantity_units",
                "",
                kComponent
            });
        } else if (canceled_qty.has_value() && *canceled_qty == 0 && !remaining_qty.has_value()) {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED,
                "quantity",
                "Partial cancellation cannot have zero canceled quantity without remaining quantity",
                raw_quantity,
                kComponent
            });
        }
    }

    if (!result.errors.empty()) {
        result.ok = false;
        return result;
    }

    result.event.order_id = std::move(order_id);
    result.event.side = canonical_side;
    result.event.price_ticks = price_ticks;
    result.event.canceled_quantity_units = canceled_qty;
    result.event.remaining_quantity_units = remaining_qty;
    result.event.semantics = semantics;
    if (!raw_side.empty()) {
        result.event.raw_side = raw_side;
    }
    if (!raw_quantity.empty()) {
        result.event.raw_quantity = raw_quantity;
    }

    result.ok = true;
    return result;
}

} // namespace lob::ingestion::event_normalization
