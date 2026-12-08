#include "ingestion/event_normalization/add_order_mapper.hpp"

#include <nlohmann/json.hpp>

#include <optional>
#include <string>

#include "ingestion/event_normalization/price_tick_converter.hpp"
#include "ingestion/event_normalization/quantity_unit_converter.hpp"
#include "ingestion/event_normalization/side_normalizer.hpp"

namespace lob::ingestion::event_normalization {

namespace {

constexpr const char* kComponent = "AddOrderMapper";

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

void append_warnings(
    std::vector<NormalizationWarning>& dst,
    const std::vector<NormalizationWarning>& src) {
    dst.insert(dst.end(), src.begin(), src.end());
}

} // namespace

AddOrderMappingResult AddOrderMapper::map(
    const sources::RawMarketRecord& record,
    const InstrumentReference& instrument,
    const MappingProfile& profile) {
    AddOrderMappingResult result;
    const nlohmann::json meta = parse_metadata_object(record.source_metadata);

    const bool explicit_aggregate =
        read_meta_bool(meta, "is_aggregate", false) ||
        read_meta_bool(meta, "aggregate", false) ||
        read_meta_bool(meta, "level_update", false);

    // Resolve order_id
    std::string order_id;
    if (record.raw_order_id.has_value()) {
        order_id = MappingProfile::trim_copy(*record.raw_order_id);
    }
    if (order_id.empty()) {
        if (const auto from_meta = read_meta_string(meta, profile.fields.order_id_field);
            from_meta.has_value()) {
            order_id = *from_meta;
        } else if (const auto fallback = read_meta_string(meta, "order_id");
                   fallback.has_value()) {
            order_id = *fallback;
        }
    }

    const bool is_aggregate = explicit_aggregate || (!profile.is_l3_feed && order_id.empty());
    if (is_aggregate && !profile.allow_aggregate_add_orders) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::AGGREGATE_EVENT_REJECTED,
            "is_aggregate",
            "Aggregate level updates cannot be mapped to AddOrderEvent unless explicitly permitted by MappingProfile",
            record.raw_event_type,
            kComponent
        });
    }

    if (!is_aggregate && order_id.empty()) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::MISSING_ORDER_ID,
            "order_id",
            "AddOrderEvent requires a non-empty order_id for individual orders",
            "",
            kComponent
        });
    }

    // Resolve and normalize side
    std::string raw_side = record.raw_side;
    if (MappingProfile::trim_copy(raw_side).empty()) {
        if (const auto from_meta = read_meta_string(meta, profile.fields.side_field);
            from_meta.has_value()) {
            raw_side = *from_meta;
        }
    }

    const SideContext side_ctx = is_aggregate ? SideContext::BookSide : SideContext::OrderSide;
    const NormalizedSideResult side_res = SideNormalizer::normalize(raw_side, side_ctx, profile);
    append_warnings(result.warnings, side_res.warnings);
    if (!side_res.ok || side_res.canonical_side == CanonicalSide::Unknown) {
        if (side_res.error.has_value()) {
            result.errors.push_back(*side_res.error);
        } else {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_SIDE,
                "side",
                "AddOrderEvent requires a valid Buy or Sell side",
                raw_side,
                kComponent
            });
        }
    }

    // Resolve and convert price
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
                "Failed to convert AddOrder price to integer ticks",
                raw_price,
                kComponent
            });
        }
    }

    // Resolve and convert quantity
    std::string raw_quantity = record.raw_quantity;
    if (MappingProfile::trim_copy(raw_quantity).empty()) {
        if (const auto from_meta = read_meta_string(meta, profile.fields.quantity_field);
            from_meta.has_value()) {
            raw_quantity = *from_meta;
        }
    }
    const QuantityUnitResult qty_res = QuantityUnitConverter::convert(
        raw_quantity, CanonicalEventType::AddOrder, instrument, profile, is_aggregate);
    append_warnings(result.warnings, qty_res.warnings);
    if (!qty_res.ok) {
        if (qty_res.error.has_value()) {
            result.errors.push_back(*qty_res.error);
        } else {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_QUANTITY,
                "quantity",
                "Failed to convert AddOrder quantity to integer units",
                raw_quantity,
                kComponent
            });
        }
    } else if (qty_res.quantity_units <= 0) {
        result.errors.push_back(NormalizationError{
            NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED,
            "quantity",
            "AddOrderEvent requires strictly positive quantity_units",
            raw_quantity,
            kComponent
        });
    }

    if (!result.errors.empty()) {
        result.ok = false;
        return result;
    }

    result.event.order_id = std::move(order_id);
    result.event.side = side_res.canonical_side;
    result.event.price_ticks = price_res.price_ticks;
    result.event.quantity_units = qty_res.quantity_units;
    result.event.order_type = read_meta_string(meta, "order_type");
    result.event.time_in_force = read_meta_string(meta, "time_in_force");
    result.event.is_aggregate = is_aggregate;
    if (!raw_price.empty()) {
        result.event.raw_price = raw_price;
    }
    if (!raw_quantity.empty()) {
        result.event.raw_quantity = raw_quantity;
    }
    if (!raw_side.empty()) {
        result.event.raw_side = raw_side;
    }

    result.ok = true;
    return result;
}

} // namespace lob::ingestion::event_normalization
