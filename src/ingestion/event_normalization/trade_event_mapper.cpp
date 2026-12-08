#include "ingestion/event_normalization/trade_event_mapper.hpp"

#include <nlohmann/json.hpp>

#include <optional>
#include <string>

#include "ingestion/event_normalization/price_tick_converter.hpp"
#include "ingestion/event_normalization/quantity_unit_converter.hpp"
#include "ingestion/event_normalization/side_normalizer.hpp"

namespace lob::ingestion::event_normalization {

namespace {

constexpr const char* kComponent = "TradeEventMapper";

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

std::optional<TradeCondition> lookup_trade_condition(
    std::string_view raw,
    const MappingProfile& profile) {
    const std::string trimmed = MappingProfile::trim_copy(raw);
    if (trimmed.empty()) {
        return std::nullopt;
    }
    const std::string key = profile.make_lookup_key(trimmed);
    if (profile.case_insensitive_matching) {
        for (const auto& [k, v] : profile.trade_condition_mapping) {
            if (MappingProfile::normalize_key(k, true) == key) {
                return v;
            }
        }
    } else {
        const auto it = profile.trade_condition_mapping.find(key);
        if (it != profile.trade_condition_mapping.end()) {
            return it->second;
        }
    }

    const std::string upper = MappingProfile::normalize_key(trimmed, true);
    if (upper == "REGULAR") {
        return TradeCondition::Regular;
    }
    if (upper == "AUCTION") {
        return TradeCondition::Auction;
    }
    if (upper == "CROSS") {
        return TradeCondition::Cross;
    }
    if (upper == "BLOCK") {
        return TradeCondition::Block;
    }
    if (upper == "SPECIAL_CONDITION" || upper == "SPECIALCONDITION") {
        return TradeCondition::SpecialCondition;
    }
    if (upper == "CORRECTION") {
        return TradeCondition::Correction;
    }
    if (upper == "CANCELLATION") {
        return TradeCondition::Cancellation;
    }
    if (upper == "UNKNOWN") {
        return TradeCondition::Unknown;
    }
    return std::nullopt;
}

void append_warnings(
    std::vector<NormalizationWarning>& dst,
    const std::vector<NormalizationWarning>& src) {
    dst.insert(dst.end(), src.begin(), src.end());
}

} // namespace

TradeEventMappingResult TradeEventMapper::map(
    const sources::RawMarketRecord& record,
    const InstrumentReference& instrument,
    const MappingProfile& profile) {
    TradeEventMappingResult result;
    const nlohmann::json meta = parse_metadata_object(record.source_metadata);

    // Price (mandatory)
    std::string raw_price = record.raw_price;
    if (MappingProfile::trim_copy(raw_price).empty()) {
        if (const auto from_meta = read_meta_string(meta, profile.fields.price_field);
            from_meta.has_value()) {
            raw_price = *from_meta;
        }
    }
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
                "Failed to convert Trade price to integer ticks",
                raw_price,
                kComponent
            });
        }
    }

    // Quantity (mandatory, strictly positive)
    std::string raw_quantity = record.raw_quantity;
    if (MappingProfile::trim_copy(raw_quantity).empty()) {
        if (const auto from_meta = read_meta_string(meta, profile.fields.quantity_field);
            from_meta.has_value()) {
            raw_quantity = *from_meta;
        }
    }
    const QuantityUnitResult qty_res = QuantityUnitConverter::convert(
        raw_quantity, CanonicalEventType::Trade, instrument, profile, false);
    append_warnings(result.warnings, qty_res.warnings);
    if (!qty_res.ok) {
        if (qty_res.error.has_value()) {
            result.errors.push_back(*qty_res.error);
        } else {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_QUANTITY,
                "quantity",
                "Failed to convert Trade quantity to integer units",
                raw_quantity,
                kComponent
            });
        }
    } else if (qty_res.quantity_units <= 0) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED,
            "quantity",
            "TradeEvent requires strictly positive quantity_units",
            raw_quantity,
            kComponent
        });
    }

    // Explicit AggressorSide (NEVER inferred from price movement)
    std::optional<std::string> raw_aggressor =
        read_meta_string(meta, profile.fields.aggressor_side_field);
    if (!raw_aggressor.has_value() && !MappingProfile::trim_copy(record.raw_side).empty()) {
        raw_aggressor = MappingProfile::trim_copy(record.raw_side);
    }

    AggressorSide aggressor_side = AggressorSide::Unknown;
    if (raw_aggressor.has_value()) {
        const NormalizedSideResult agg_res =
            SideNormalizer::normalize_aggressor_side(*raw_aggressor, profile, true);
        append_warnings(result.warnings, agg_res.warnings);
        if (!agg_res.ok) {
            if (agg_res.error.has_value()) {
                result.errors.push_back(*agg_res.error);
            } else {
                result.errors.push_back(NormalizationError{
                    NormalizationErrorCode::INVALID_AGGRESSOR_SIDE,
                    "aggressor_side",
                    "Invalid aggressor_side on TradeEvent",
                    *raw_aggressor,
                    kComponent
                });
            }
        } else {
            aggressor_side = agg_res.aggressor_side;
        }
    }

    // TradeCondition & correction/cancellation semantics preservation
    TradeCondition condition = TradeCondition::Regular;
    const std::optional<std::string> raw_condition =
        read_meta_string(meta, profile.fields.trade_condition_field);
    bool explicit_condition = false;

    if (raw_condition.has_value()) {
        explicit_condition = true;
        if (const auto mapped = lookup_trade_condition(*raw_condition, profile); mapped.has_value()) {
            condition = *mapped;
        } else {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_TRADE_CONDITION,
                "trade_condition",
                "Unrecognized trade condition '" + *raw_condition + "'",
                *raw_condition,
                kComponent
            });
        }
    } else {
        // Check if raw_event_type itself carries condition semantics (e.g. TRADE_CORRECTION / BUST)
        const std::string evt_key = profile.make_lookup_key(record.raw_event_type);
        if (profile.case_insensitive_matching) {
            for (const auto& [k, v] : profile.trade_condition_mapping) {
                if (MappingProfile::normalize_key(k, true) == evt_key) {
                    condition = v;
                    explicit_condition = true;
                    break;
                }
            }
        } else {
            const auto it = profile.trade_condition_mapping.find(evt_key);
            if (it != profile.trade_condition_mapping.end()) {
                condition = it->second;
                explicit_condition = true;
            }
        }
    }

    const bool flag_cancellation =
        read_meta_bool(meta, "is_cancellation", false) ||
        read_meta_bool(meta, "is_trade_cancel", false);
    const bool flag_correction =
        read_meta_bool(meta, "is_correction", false) ||
        read_meta_bool(meta, "is_trade_correction", false);

    if (flag_cancellation && (!explicit_condition || condition == TradeCondition::Regular)) {
        condition = TradeCondition::Cancellation;
    } else if (flag_correction && (!explicit_condition || condition == TradeCondition::Regular)) {
        condition = TradeCondition::Correction;
    }

    const bool is_corr_or_cancel =
        (condition == TradeCondition::Correction ||
         condition == TradeCondition::Cancellation ||
         flag_correction ||
         flag_cancellation);

    // Ensure correction/cancellation is never mapped to an ordinary Regular trade
    if (is_corr_or_cancel && condition == TradeCondition::Regular) {
        condition = flag_cancellation ? TradeCondition::Cancellation : TradeCondition::Correction;
    }

    const std::optional<std::string> original_trade_id = read_meta_string(meta, "original_trade_id");
    if (is_corr_or_cancel && !original_trade_id.has_value()) {
        result.warnings.push_back(NormalizationWarning{
            "MISSING_ORIGINAL_TRADE_ID",
            "original_trade_id",
            "Trade correction/cancellation does not reference an original_trade_id",
            record.raw_event_type,
            kComponent
        });
    }

    if (!result.errors.empty()) {
        result.ok = false;
        return result;
    }

    result.event.trade_id = read_meta_string(meta, profile.fields.trade_id_field);
    if (!result.event.trade_id.has_value()) {
        result.event.trade_id = read_meta_string(meta, "trade_id");
    }
    result.event.price_ticks = price_res.price_ticks;
    result.event.quantity_units = qty_res.quantity_units;
    result.event.aggressor_side = aggressor_side;
    result.event.condition = condition;
    result.event.maker_order_id = read_meta_string(meta, "maker_order_id");
    result.event.taker_order_id = read_meta_string(meta, "taker_order_id");
    result.event.buy_order_id = read_meta_string(meta, "buy_order_id");
    result.event.sell_order_id = read_meta_string(meta, "sell_order_id");
    result.event.original_trade_id = original_trade_id;
    result.event.is_correction_or_cancellation = is_corr_or_cancel;
    result.event.raw_aggressor_side = raw_aggressor;
    result.event.raw_condition = raw_condition;
    if (!raw_price.empty()) {
        result.event.raw_price = raw_price;
    }
    if (!raw_quantity.empty()) {
        result.event.raw_quantity = raw_quantity;
    }

    result.ok = true;
    return result;
}

} // namespace lob::ingestion::event_normalization
