#pragma once

#include <cstdint>
#include <optional>
#include <string>

#include "ingestion/validation/engine/decimal_value.hpp"

namespace lob::ingestion::event_normalization {

struct InstrumentReference {
    std::string instrument_id;
    std::string venue_id;
    std::string symbol;
    std::string asset_class;
    std::string instrument_type;
    std::string currency;

    std::string tick_size_str;
    validation::DecimalValue tick_size{};

    std::string quantity_unit{"shares"};
    std::uint8_t quantity_scale{0};
    std::string lot_size_str{"1"};
    validation::DecimalValue lot_size{1, 0, false};
    std::int64_t minimum_quantity_increment{1};

    std::string contract_multiplier_str{"1"};
    validation::DecimalValue contract_multiplier{1, 0, false};

    bool require_positive_price{true};
    bool allow_fractional_quantity{false};

    std::optional<std::string> expiry;
    std::optional<std::string> strike;

    std::optional<std::int64_t> valid_from_ns;
    std::optional<std::int64_t> valid_to_ns;
    std::string metadata_version{"1.0.0"};

    [[nodiscard]] bool is_active_at(std::int64_t event_time_ns) const noexcept {
        if (valid_from_ns.has_value() && event_time_ns < *valid_from_ns) {
            return false;
        }
        if (valid_to_ns.has_value() && event_time_ns >= *valid_to_ns) {
            return false;
        }
        return true;
    }

    [[nodiscard]] bool has_valid_tick_size() const noexcept {
        return tick_size.is_positive();
    }

    [[nodiscard]] bool has_valid_lot_size() const noexcept {
        return lot_size.is_positive();
    }
};

} // namespace lob::ingestion::event_normalization
