#include "ingestion/event_normalization/depth_snapshot_mapper.hpp"

#include <nlohmann/json.hpp>

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_set>

#include "ingestion/event_normalization/price_tick_converter.hpp"
#include "ingestion/event_normalization/quantity_unit_converter.hpp"
#include "ingestion/event_normalization/side_normalizer.hpp"

namespace lob::ingestion::event_normalization {

namespace {

constexpr const char* kComponent = "DepthSnapshotMapper";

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

std::optional<std::string> json_value_to_string(const nlohmann::json& val) {
    if (val.is_null()) {
        return std::nullopt;
    }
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

std::optional<std::string> read_meta_string(
    const nlohmann::json& meta,
    const std::string& key) {
    if (key.empty() || !meta.contains(key)) {
        return std::nullopt;
    }
    return json_value_to_string(meta[key]);
}

std::optional<bool> read_meta_optional_bool(
    const nlohmann::json& meta,
    const std::string& key) {
    if (key.empty() || !meta.contains(key) || meta[key].is_null()) {
        return std::nullopt;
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
    return std::nullopt;
}

std::optional<std::uint64_t> read_meta_u64(
    const nlohmann::json& meta,
    const std::string& key) {
    if (key.empty() || !meta.contains(key) || meta[key].is_null()) {
        return std::nullopt;
    }
    const auto& val = meta[key];
    if (val.is_number_unsigned()) {
        return val.get<std::uint64_t>();
    }
    if (val.is_number_integer()) {
        const auto signed_v = val.get<std::int64_t>();
        if (signed_v >= 0) {
            return static_cast<std::uint64_t>(signed_v);
        }
    }
    return std::nullopt;
}

std::optional<std::uint32_t> read_meta_u32(
    const nlohmann::json& meta,
    const std::string& key) {
    const auto v = read_meta_u64(meta, key);
    if (!v.has_value() || *v > 0xFFFFFFFFULL) {
        return std::nullopt;
    }
    return static_cast<std::uint32_t>(*v);
}

SnapshotType parse_snapshot_type(
    const std::optional<std::string>& raw_type,
    const std::string& raw_event_type) {
    if (raw_type.has_value()) {
        const std::string upper = MappingProfile::normalize_key(*raw_type, true);
        if (upper == "FULL_DEPTH" || upper == "FULLDEPTH" || upper == "FULL") {
            return SnapshotType::FullDepth;
        }
        if (upper == "PARTIAL_DEPTH" || upper == "PARTIALDEPTH" || upper == "PARTIAL") {
            return SnapshotType::PartialDepth;
        }
        if (upper == "TOP_OF_BOOK" || upper == "TOPOFBOOK" || upper == "TOB") {
            return SnapshotType::TopOfBook;
        }
        if (upper == "INCREMENTAL_UPDATE" || upper == "INCREMENTALUPDATE" ||
            upper == "INCREMENTAL" || upper == "DELTA") {
            return SnapshotType::IncrementalUpdate;
        }
        if (upper == "UNKNOWN") {
            return SnapshotType::Unknown;
        }
    }
    const std::string evt_upper = MappingProfile::normalize_key(raw_event_type, true);
    if (evt_upper.find("UPDATE") != std::string::npos ||
        evt_upper.find("DELTA") != std::string::npos ||
        evt_upper.find("INCREMENTAL") != std::string::npos) {
        return SnapshotType::IncrementalUpdate;
    }
    return SnapshotType::FullDepth;
}

SnapshotCompleteness parse_snapshot_completeness(
    const nlohmann::json& meta,
    const MappingProfile& profile,
    SnapshotType snapshot_type) {
    if (const auto raw_comp = read_meta_string(meta, profile.fields.snapshot_completeness_field);
        raw_comp.has_value()) {
        const std::string upper = MappingProfile::normalize_key(*raw_comp, true);
        if (upper == "COMPLETE" || upper == "FULL") {
            return SnapshotCompleteness::Complete;
        }
        if (upper == "PARTIAL" || upper == "INCOMPLETE") {
            return SnapshotCompleteness::Partial;
        }
        if (upper == "UNKNOWN") {
            return SnapshotCompleteness::Unknown;
        }
    }
    if (const auto is_complete = read_meta_optional_bool(meta, "is_complete");
        is_complete.has_value()) {
        return *is_complete ? SnapshotCompleteness::Complete : SnapshotCompleteness::Partial;
    }
    if (snapshot_type == SnapshotType::PartialDepth || snapshot_type == SnapshotType::TopOfBook) {
        return SnapshotCompleteness::Partial;
    }
    return SnapshotCompleteness::Unknown;
}

void append_warnings(
    std::vector<NormalizationWarning>& dst,
    const std::vector<NormalizationWarning>& src) {
    dst.insert(dst.end(), src.begin(), src.end());
}

void parse_side_levels(
    const nlohmann::json& levels_json,
    const std::string& side_label,
    bool is_l3,
    SnapshotType snapshot_type,
    const InstrumentReference& instrument,
    const MappingProfile& profile,
    std::vector<PriceLevel>& out_levels,
    std::vector<NormalizationError>& errors,
    std::vector<NormalizationWarning>& warnings) {
    if (!levels_json.is_array()) {
        errors.push_back(NormalizationError{
            NormalizationErrorCode::INVALID_SNAPSHOT_LEVEL,
            side_label,
            "Snapshot '" + side_label + "' field must be a JSON array",
            levels_json.dump(),
            kComponent
        });
        return;
    }

    std::unordered_set<std::int64_t> seen_prices;
    std::unordered_set<std::string> seen_order_ids;
    out_levels.reserve(levels_json.size());

    for (std::size_t idx = 0; idx < levels_json.size(); ++idx) {
        const auto& entry = levels_json[idx];
        const std::string field_path = side_label + "[" + std::to_string(idx) + "]";

        std::optional<std::string> raw_price;
        std::optional<std::string> raw_qty;
        std::optional<std::uint32_t> order_count;
        std::optional<std::uint32_t> level_position;
        std::optional<std::string> order_id;

        if (entry.is_object()) {
            raw_price = read_meta_string(entry, "price");
            if (!raw_price.has_value()) {
                raw_price = read_meta_string(entry, "px");
            }
            raw_qty = read_meta_string(entry, "quantity");
            if (!raw_qty.has_value()) {
                raw_qty = read_meta_string(entry, "qty");
            }
            if (!raw_qty.has_value()) {
                raw_qty = read_meta_string(entry, "size");
            }
            order_count = read_meta_u32(entry, "order_count");
            level_position = read_meta_u32(entry, "level_position");
            if (is_l3) {
                order_id = read_meta_string(entry, "order_id");
            }
        } else if (entry.is_array() && entry.size() >= 2) {
            raw_price = json_value_to_string(entry[0]);
            raw_qty = json_value_to_string(entry[1]);
            if (entry.size() >= 3 && entry[2].is_number_unsigned()) {
                const auto cnt = entry[2].get<std::uint64_t>();
                if (cnt <= 0xFFFFFFFFULL) {
                    order_count = static_cast<std::uint32_t>(cnt);
                }
            }
            if (is_l3 && entry.size() >= 4) {
                order_id = json_value_to_string(entry[3]);
            }
        } else {
            errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_SNAPSHOT_LEVEL,
                field_path,
                "Snapshot level entry must be an object or [price, quantity] array",
                entry.dump(),
                kComponent
            });
            continue;
        }

        if (!raw_price.has_value() || !raw_qty.has_value()) {
            errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_SNAPSHOT_LEVEL,
                field_path,
                "Snapshot level is missing price or quantity",
                entry.dump(),
                kComponent
            });
            continue;
        }

        const PriceTickResult price_res =
            PriceTickConverter::normalize_and_convert(*raw_price, instrument, profile);
        append_warnings(warnings, price_res.warnings);
        if (!price_res.ok) {
            errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_SNAPSHOT_LEVEL,
                field_path + ".price",
                price_res.error.has_value()
                    ? price_res.error->message
                    : "Invalid snapshot level price",
                *raw_price,
                kComponent
            });
            continue;
        }

        const QuantityUnitResult qty_res = QuantityUnitConverter::convert(
            *raw_qty, CanonicalEventType::DepthSnapshot, instrument, profile, !is_l3);
        append_warnings(warnings, qty_res.warnings);
        std::int64_t quantity_units = 0;
        if (!qty_res.ok) {
            if (snapshot_type == SnapshotType::IncrementalUpdate &&
                qty_res.error.has_value() &&
                qty_res.error->code == NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED) {
                quantity_units = 0;
            } else {
                errors.push_back(NormalizationError{
                    NormalizationErrorCode::INVALID_SNAPSHOT_LEVEL,
                    field_path + ".quantity",
                    qty_res.error.has_value()
                        ? qty_res.error->message
                        : "Invalid snapshot level quantity",
                    *raw_qty,
                    kComponent
                });
                continue;
            }
        } else {
            quantity_units = qty_res.quantity_units;
        }

        if (quantity_units < 0) {
            errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_SNAPSHOT_LEVEL,
                field_path + ".quantity",
                "Snapshot level quantity_units cannot be negative",
                *raw_qty,
                kComponent
            });
            continue;
        }

        if (snapshot_type != SnapshotType::IncrementalUpdate && quantity_units == 0) {
            errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_SNAPSHOT_LEVEL,
                field_path + ".quantity",
                "Non-incremental snapshot level requires strictly positive quantity_units",
                *raw_qty,
                kComponent
            });
            continue;
        }

        if (is_l3) {
            if (!order_id.has_value() || order_id->empty()) {
                errors.push_back(NormalizationError{
                    NormalizationErrorCode::MISSING_ORDER_ID,
                    field_path + ".order_id",
                    "L3 DepthSnapshot level requires an explicit order_id",
                    entry.dump(),
                    kComponent
                });
                continue;
            }
            if (!seen_order_ids.insert(*order_id).second) {
                errors.push_back(NormalizationError{
                    NormalizationErrorCode::DUPLICATE_SNAPSHOT_LEVEL,
                    field_path + ".order_id",
                    "Duplicate order_id '" + *order_id + "' in L3 snapshot " + side_label,
                    *order_id,
                    kComponent
                });
                continue;
            }
        } else {
            // L2: NEVER manufacture order IDs; reject duplicate price levels on the same side
            if (!seen_prices.insert(price_res.price_ticks).second) {
                errors.push_back(NormalizationError{
                    NormalizationErrorCode::DUPLICATE_SNAPSHOT_LEVEL,
                    field_path + ".price",
                    "Duplicate price_ticks " + std::to_string(price_res.price_ticks) +
                        " in L2 snapshot " + side_label,
                    *raw_price,
                    kComponent
                });
                continue;
            }
        }

        PriceLevel level;
        level.price_ticks = price_res.price_ticks;
        level.quantity_units = quantity_units;
        level.order_count = order_count;
        level.level_position = level_position;
        if (is_l3) {
            level.order_id = order_id;
        } else {
            level.order_id = std::nullopt;
        }
        out_levels.push_back(std::move(level));
    }
}

} // namespace

DepthSnapshotMappingResult DepthSnapshotMapper::map(
    const sources::RawMarketRecord& record,
    const InstrumentReference& instrument,
    const MappingProfile& profile) {
    DepthSnapshotMappingResult result;
    const nlohmann::json meta = parse_metadata_object(record.source_metadata);

    // Determine L2 vs L3
    bool is_l3 = profile.is_l3_feed;
    if (const auto explicit_l3 = read_meta_optional_bool(meta, "is_l3"); explicit_l3.has_value()) {
        is_l3 = *explicit_l3;
    } else if (const auto book_level = read_meta_string(meta, "book_level");
               book_level.has_value()) {
        const std::string upper = MappingProfile::normalize_key(*book_level, true);
        if (upper == "L2") {
            is_l3 = false;
        } else if (upper == "L3") {
            is_l3 = true;
        }
    }

    const SnapshotType snapshot_type = parse_snapshot_type(
        read_meta_string(meta, profile.fields.snapshot_type_field),
        record.raw_event_type);
    const SnapshotCompleteness completeness =
        parse_snapshot_completeness(meta, profile, snapshot_type);

    std::optional<std::uint64_t> snapshot_sequence = read_meta_u64(meta, "snapshot_sequence");
    if (!snapshot_sequence.has_value()) {
        snapshot_sequence = record.source_sequence;
    }
    const std::optional<std::uint32_t> depth_levels = read_meta_u32(meta, "depth_levels");

    const std::string& bids_key = profile.fields.bids_field.empty()
        ? std::string("bids")
        : profile.fields.bids_field;
    const std::string& asks_key = profile.fields.asks_field.empty()
        ? std::string("asks")
        : profile.fields.asks_field;

    const bool has_bids_array = meta.contains(bids_key) && !meta[bids_key].is_null();
    const bool has_asks_array = meta.contains(asks_key) && !meta[asks_key].is_null();

    std::vector<PriceLevel> bids;
    std::vector<PriceLevel> asks;

    if (has_bids_array) {
        parse_side_levels(
            meta[bids_key], "bids", is_l3, snapshot_type, instrument, profile,
            bids, result.errors, result.warnings);
    }
    if (has_asks_array) {
        parse_side_levels(
            meta[asks_key], "asks", is_l3, snapshot_type, instrument, profile,
            asks, result.errors, result.warnings);
    }

    // Single-level fallback if neither bids nor asks arrays were provided in metadata
    if (!has_bids_array && !has_asks_array &&
        !MappingProfile::trim_copy(record.raw_price).empty() &&
        !MappingProfile::trim_copy(record.raw_quantity).empty()) {
        const NormalizedSideResult side_res =
            SideNormalizer::normalize_book_side(record.raw_side, profile);
        append_warnings(result.warnings, side_res.warnings);
        if (!side_res.ok || side_res.canonical_side == CanonicalSide::Unknown) {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::INVALID_SIDE,
                "side",
                "Single-level DepthSnapshot record requires a valid book side",
                record.raw_side,
                kComponent
            });
        } else {
            nlohmann::json single_entry = nlohmann::json::object();
            single_entry["price"] = record.raw_price;
            single_entry["quantity"] = record.raw_quantity;
            if (is_l3 && record.raw_order_id.has_value() &&
                !MappingProfile::trim_copy(*record.raw_order_id).empty()) {
                single_entry["order_id"] = *record.raw_order_id;
            }
            nlohmann::json arr = nlohmann::json::array({single_entry});
            if (side_res.canonical_side == CanonicalSide::Buy) {
                parse_side_levels(
                    arr, "bids", is_l3, snapshot_type, instrument, profile,
                    bids, result.errors, result.warnings);
            } else {
                parse_side_levels(
                    arr, "asks", is_l3, snapshot_type, instrument, profile,
                    asks, result.errors, result.warnings);
            }
        }
    }

    // Check empty snapshot
    if (bids.empty() && asks.empty() && result.errors.empty()) {
        const bool allow_empty = read_meta_optional_bool(meta, "allow_empty").value_or(false);
        if (allow_empty) {
            result.warnings.push_back(NormalizationWarning{
                "EMPTY_SNAPSHOT",
                "snapshot",
                "DepthSnapshotEvent has no bid or ask levels (explicitly allowed)",
                record.raw_event_type,
                kComponent
            });
        } else {
            result.errors.push_back(NormalizationError{
                NormalizationErrorCode::EMPTY_SNAPSHOT,
                "snapshot",
                "DepthSnapshotEvent must contain at least one bid or ask level",
                record.raw_event_type,
                kComponent
            });
        }
    }

    if (!result.errors.empty()) {
        result.ok = false;
        return result;
    }

    result.event.snapshot_type = snapshot_type;
    result.event.completeness = completeness;
    result.event.is_l3 = is_l3;
    result.event.snapshot_sequence = snapshot_sequence;
    result.event.depth_levels = depth_levels;
    result.event.bids = std::move(bids);
    result.event.asks = std::move(asks);

    result.ok = true;
    return result;
}

} // namespace lob::ingestion::event_normalization
