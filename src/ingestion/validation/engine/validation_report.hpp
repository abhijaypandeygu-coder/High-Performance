#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace lob::ingestion::validation {

enum class ValidationStatus {
    Valid,
    Invalid,
    RequiresReview
};

enum class CanonicalEventAction {
    Unknown,
    Add,
    Cancel,
    Modify,
    Trade,
    Snapshot,
    Custom
};

enum class CanonicalSide {
    Unknown,
    Buy,
    Sell
};

enum class QuarantineCategory {
    MissingRequiredField,
    DataTypeViolation,
    PriceViolation,
    QuantityViolation,
    InvalidOrderSide,
    InvalidEventAction,
    TickSizeViolation,
    LotSizeViolation,
    MalformedRecord,
    AmbiguousOrReviewRequired
};

inline std::string to_string(ValidationStatus status) {
    switch (status) {
        case ValidationStatus::Valid: return "VALID";
        case ValidationStatus::Invalid: return "INVALID";
        case ValidationStatus::RequiresReview: return "REQUIRES_REVIEW";
    }
    return "UNKNOWN";
}

inline std::string to_string(CanonicalEventAction action) {
    switch (action) {
        case CanonicalEventAction::Unknown: return "UNKNOWN";
        case CanonicalEventAction::Add: return "ADD";
        case CanonicalEventAction::Cancel: return "CANCEL";
        case CanonicalEventAction::Modify: return "MODIFY";
        case CanonicalEventAction::Trade: return "TRADE";
        case CanonicalEventAction::Snapshot: return "SNAPSHOT";
        case CanonicalEventAction::Custom: return "CUSTOM";
    }
    return "UNKNOWN";
}

inline std::string to_string(CanonicalSide side) {
    switch (side) {
        case CanonicalSide::Unknown: return "UNKNOWN";
        case CanonicalSide::Buy: return "BUY";
        case CanonicalSide::Sell: return "SELL";
    }
    return "UNKNOWN";
}

inline std::string to_string(QuarantineCategory cat) {
    switch (cat) {
        case QuarantineCategory::MissingRequiredField: return "missing_required_fields";
        case QuarantineCategory::DataTypeViolation: return "data_type_violations";
        case QuarantineCategory::PriceViolation: return "price_violations";
        case QuarantineCategory::QuantityViolation: return "quantity_violations";
        case QuarantineCategory::InvalidOrderSide: return "invalid_order_side";
        case QuarantineCategory::InvalidEventAction: return "invalid_event_action";
        case QuarantineCategory::TickSizeViolation: return "tick_size_violations";
        case QuarantineCategory::LotSizeViolation: return "lot_size_violations";
        case QuarantineCategory::MalformedRecord: return "malformed_record";
        case QuarantineCategory::AmbiguousOrReviewRequired: return "ambiguous_or_review_required";
    }
    return "unknown";
}

struct ValidationError {
    std::string rule_id;
    std::string error_code;
    std::string field_name;
    std::string expected_type;
    std::string actual_type;
    std::string original_value;
    std::string message;
    QuarantineCategory category{QuarantineCategory::MalformedRecord};
};

struct ValidationReport {
    std::string source_id;
    std::string record_id;
    std::uint64_t record_index{0};
    std::string instrument_id;
    std::string original_event_action;
    CanonicalEventAction canonical_event_action{CanonicalEventAction::Unknown};
    std::string canonical_action_name;
    std::string original_side;
    CanonicalSide canonical_side{CanonicalSide::Unknown};
    std::optional<std::int64_t> calculated_price_ticks;

    ValidationStatus status{ValidationStatus::Valid};
    std::vector<ValidationError> errors;
    std::vector<QuarantineCategory> categories;

    std::string schema_version{"1.0"};
    std::string instrument_rule_version{"1.0"};
    std::int64_t validation_timestamp_ns{0};

    [[nodiscard]] bool is_valid() const noexcept { return status == ValidationStatus::Valid; }
};

struct BatchValidationReport {
    std::vector<ValidationReport> reports;
    std::vector<std::size_t> valid_indices;
    std::vector<std::size_t> invalid_indices;
    std::vector<std::size_t> review_indices;
    std::size_t valid_count{0};
    std::size_t invalid_count{0};
    std::size_t review_count{0};
};

} // namespace lob::ingestion::validation
