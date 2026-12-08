#pragma once

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>

#include "ingestion/event_normalization/event_types.hpp"

namespace lob::ingestion::event_normalization {

struct PriceFieldConfig {
    PriceRepresentation representation{PriceRepresentation::DecimalString};
    std::int32_t scale{0};
    ConversionPolicy policy{ConversionPolicy::StrictGrid};
    std::uint8_t max_decimal_places{12};
    bool allow_negative_prices{false};
};

struct QuantityFieldConfig {
    QuantityRepresentation representation{QuantityRepresentation::Integer};
    std::int32_t scale{0};
    ConversionPolicy policy{ConversionPolicy::StrictGrid};
    bool apply_contract_multiplier{false};
    bool allow_zero_quantity_on_cancel{true};
};

struct FieldNameConfig {
    std::string event_type_field{"raw_event_type"};
    std::string side_field{"raw_side"};
    std::string aggressor_side_field{"aggressor_side"};
    std::string price_field{"raw_price"};
    std::string quantity_field{"raw_quantity"};
    std::string order_id_field{"raw_order_id"};
    std::string trade_id_field{"trade_id"};
    std::string trade_condition_field{"trade_condition"};
    std::string cancel_semantics_field{"cancel_semantics"};
    std::string modify_semantics_field{"modify_semantics"};
    std::string previous_price_field{"previous_price"};
    std::string previous_quantity_field{"previous_quantity"};
    std::string remaining_quantity_field{"remaining_quantity"};
    std::string snapshot_type_field{"snapshot_type"};
    std::string snapshot_completeness_field{"snapshot_completeness"};
    std::string bids_field{"bids"};
    std::string asks_field{"asks"};
};

struct MappingProfile {
    std::string profile_id;
    std::string version{"1.0.0"};
    std::string source_id;
    std::string provider_id;
    std::string feed_id;

    bool case_insensitive_matching{true};
    bool allow_aggregate_add_orders{false};
    bool is_l3_feed{true};

    std::unordered_map<std::string, CanonicalEventType> event_actions;
    std::unordered_map<std::string, CanonicalSide> side_mapping;
    std::unordered_map<std::string, CanonicalSide> book_side_mapping;
    std::unordered_map<std::string, AggressorSide> aggressor_side_mapping;
    std::unordered_map<std::string, TradeCondition> trade_condition_mapping;
    std::unordered_map<std::string, CancellationSemantics> cancellation_semantics_mapping;
    std::unordered_map<std::string, ModificationSemantics> modification_semantics_mapping;

    PriceFieldConfig price_config;
    QuantityFieldConfig quantity_config;
    FieldNameConfig fields;

    [[nodiscard]] static std::string trim_copy(std::string_view sv) {
        std::size_t start = 0;
        while (start < sv.size() && std::isspace(static_cast<unsigned char>(sv[start]))) {
            ++start;
        }
        std::size_t end = sv.size();
        while (end > start && std::isspace(static_cast<unsigned char>(sv[end - 1]))) {
            --end;
        }
        return std::string(sv.substr(start, end - start));
    }

    [[nodiscard]] static std::string normalize_key(std::string_view sv, bool case_insensitive) {
        std::string trimmed = trim_copy(sv);
        if (case_insensitive) {
            std::transform(trimmed.begin(), trimmed.end(), trimmed.begin(),
                           [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
        }
        return trimmed;
    }

    [[nodiscard]] std::string make_lookup_key(std::string_view sv) const {
        return normalize_key(sv, case_insensitive_matching);
    }
};

} // namespace lob::ingestion::event_normalization
