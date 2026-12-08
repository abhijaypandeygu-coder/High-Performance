#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace lob::ingestion::event_normalization {

enum class CanonicalEventType {
    AddOrder,
    CancelOrder,
    ModifyOrder,
    Trade,
    DepthSnapshot,
    Unknown
};

inline std::string to_string(CanonicalEventType type) {
    switch (type) {
        case CanonicalEventType::AddOrder: return "AddOrder";
        case CanonicalEventType::CancelOrder: return "CancelOrder";
        case CanonicalEventType::ModifyOrder: return "ModifyOrder";
        case CanonicalEventType::Trade: return "Trade";
        case CanonicalEventType::DepthSnapshot: return "DepthSnapshot";
        case CanonicalEventType::Unknown: return "Unknown";
    }
    return "Unknown";
}

enum class CanonicalSide {
    Buy,
    Sell,
    Unknown
};

inline std::string to_string(CanonicalSide side) {
    switch (side) {
        case CanonicalSide::Buy: return "Buy";
        case CanonicalSide::Sell: return "Sell";
        case CanonicalSide::Unknown: return "Unknown";
    }
    return "Unknown";
}

enum class SideContext {
    OrderSide,
    BookSide,
    AggressorSide
};

inline std::string to_string(SideContext context) {
    switch (context) {
        case SideContext::OrderSide: return "OrderSide";
        case SideContext::BookSide: return "BookSide";
        case SideContext::AggressorSide: return "AggressorSide";
    }
    return "Unknown";
}

enum class AggressorSide {
    BuyerInitiated,
    SellerInitiated,
    Unknown
};

inline std::string to_string(AggressorSide side) {
    switch (side) {
        case AggressorSide::BuyerInitiated: return "BuyerInitiated";
        case AggressorSide::SellerInitiated: return "SellerInitiated";
        case AggressorSide::Unknown: return "Unknown";
    }
    return "Unknown";
}

enum class CancellationSemantics {
    Full,
    Partial,
    LevelReduction,
    Unknown
};

inline std::string to_string(CancellationSemantics semantics) {
    switch (semantics) {
        case CancellationSemantics::Full: return "Full";
        case CancellationSemantics::Partial: return "Partial";
        case CancellationSemantics::LevelReduction: return "LevelReduction";
        case CancellationSemantics::Unknown: return "Unknown";
    }
    return "Unknown";
}

enum class ModificationType {
    PriceOnly,
    QuantityOnly,
    PriceAndQuantity,
    Other,
    Unknown
};

inline std::string to_string(ModificationType type) {
    switch (type) {
        case ModificationType::PriceOnly: return "PriceOnly";
        case ModificationType::QuantityOnly: return "QuantityOnly";
        case ModificationType::PriceAndQuantity: return "PriceAndQuantity";
        case ModificationType::Other: return "Other";
        case ModificationType::Unknown: return "Unknown";
    }
    return "Unknown";
}

enum class ModificationSemantics {
    InPlace,
    CancelReplace,
    PriorityLosing,
    ProviderSpecific,
    Unknown
};

inline std::string to_string(ModificationSemantics semantics) {
    switch (semantics) {
        case ModificationSemantics::InPlace: return "InPlace";
        case ModificationSemantics::CancelReplace: return "CancelReplace";
        case ModificationSemantics::PriorityLosing: return "PriorityLosing";
        case ModificationSemantics::ProviderSpecific: return "ProviderSpecific";
        case ModificationSemantics::Unknown: return "Unknown";
    }
    return "Unknown";
}

enum class TradeCondition {
    Regular,
    Auction,
    Cross,
    Block,
    SpecialCondition,
    Correction,
    Cancellation,
    Unknown
};

inline std::string to_string(TradeCondition condition) {
    switch (condition) {
        case TradeCondition::Regular: return "Regular";
        case TradeCondition::Auction: return "Auction";
        case TradeCondition::Cross: return "Cross";
        case TradeCondition::Block: return "Block";
        case TradeCondition::SpecialCondition: return "SpecialCondition";
        case TradeCondition::Correction: return "Correction";
        case TradeCondition::Cancellation: return "Cancellation";
        case TradeCondition::Unknown: return "Unknown";
    }
    return "Unknown";
}

enum class SnapshotType {
    FullDepth,
    PartialDepth,
    TopOfBook,
    IncrementalUpdate,
    Unknown
};

inline std::string to_string(SnapshotType type) {
    switch (type) {
        case SnapshotType::FullDepth: return "FullDepth";
        case SnapshotType::PartialDepth: return "PartialDepth";
        case SnapshotType::TopOfBook: return "TopOfBook";
        case SnapshotType::IncrementalUpdate: return "IncrementalUpdate";
        case SnapshotType::Unknown: return "Unknown";
    }
    return "Unknown";
}

enum class SnapshotCompleteness {
    Complete,
    Partial,
    Unknown
};

inline std::string to_string(SnapshotCompleteness completeness) {
    switch (completeness) {
        case SnapshotCompleteness::Complete: return "Complete";
        case SnapshotCompleteness::Partial: return "Partial";
        case SnapshotCompleteness::Unknown: return "Unknown";
    }
    return "Unknown";
}

enum class PriceRepresentation {
    DecimalString,
    Integer,
    ScaledInteger,
    FixedPoint,
    DoubleUpstream
};

inline std::string to_string(PriceRepresentation rep) {
    switch (rep) {
        case PriceRepresentation::DecimalString: return "DecimalString";
        case PriceRepresentation::Integer: return "Integer";
        case PriceRepresentation::ScaledInteger: return "ScaledInteger";
        case PriceRepresentation::FixedPoint: return "FixedPoint";
        case PriceRepresentation::DoubleUpstream: return "DoubleUpstream";
    }
    return "Unknown";
}

enum class QuantityRepresentation {
    Integer,
    DecimalString,
    ScaledInteger,
    LotBased,
    Contract
};

inline std::string to_string(QuantityRepresentation rep) {
    switch (rep) {
        case QuantityRepresentation::Integer: return "Integer";
        case QuantityRepresentation::DecimalString: return "DecimalString";
        case QuantityRepresentation::ScaledInteger: return "ScaledInteger";
        case QuantityRepresentation::LotBased: return "LotBased";
        case QuantityRepresentation::Contract: return "Contract";
    }
    return "Unknown";
}

enum class ConversionPolicy {
    Exact,
    StrictGrid
};

inline std::string to_string(ConversionPolicy policy) {
    switch (policy) {
        case ConversionPolicy::Exact: return "Exact";
        case ConversionPolicy::StrictGrid: return "StrictGrid";
    }
    return "Unknown";
}

enum class NormalizationStatus {
    Normalized,
    Warning,
    Failed
};

inline std::string to_string(NormalizationStatus status) {
    switch (status) {
        case NormalizationStatus::Normalized: return "Normalized";
        case NormalizationStatus::Warning: return "Warning";
        case NormalizationStatus::Failed: return "Failed";
    }
    return "Unknown";
}

enum class NormalizationErrorCode {
    None,
    UNKNOWN_EVENT_TYPE,
    AMBIGUOUS_EVENT_TYPE,
    UNSUPPORTED_EVENT_TYPE,
    MISSING_EVENT_TYPE,
    MISSING_MAPPING_PROFILE,
    INVALID_MAPPING_PROFILE,
    UNKNOWN_INSTRUMENT,
    AMBIGUOUS_INSTRUMENT,
    EXPIRED_INSTRUMENT,
    MISSING_INSTRUMENT_METADATA,
    INVALID_SIDE,
    MISSING_SIDE,
    AMBIGUOUS_SIDE,
    INVALID_AGGRESSOR_SIDE,
    INVALID_PRICE,
    MISSING_PRICE,
    NON_FINITE_PRICE,
    NEGATIVE_PRICE_PROHIBITED,
    PRICE_OVERFLOW,
    PRICE_PRECISION_EXCEEDED,
    INVALID_TICK_SIZE,
    PRICE_OFF_TICK_GRID,
    TICK_CONVERSION_OVERFLOW,
    INVALID_QUANTITY,
    MISSING_QUANTITY,
    NEGATIVE_QUANTITY,
    ZERO_QUANTITY_PROHIBITED,
    FRACTIONAL_QUANTITY_PROHIBITED,
    INVALID_LOT_SIZE,
    QUANTITY_OFF_LOT_GRID,
    QUANTITY_BELOW_MINIMUM,
    QUANTITY_PRECISION_LOSS,
    QUANTITY_OVERFLOW,
    MISSING_ORDER_ID,
    AGGREGATE_EVENT_REJECTED,
    INVALID_CANCELLATION_SEMANTICS,
    INVALID_MODIFICATION_PAYLOAD,
    INVALID_TRADE_CONDITION,
    INVALID_SNAPSHOT_LEVEL,
    DUPLICATE_SNAPSHOT_LEVEL,
    EMPTY_SNAPSHOT,
    INVARIANT_VIOLATION,
    MISSING_REQUIRED_FIELD,
    INVALID_TIMESTAMP,
    METADATA_VERSION_UNAVAILABLE
};

inline std::string to_string(NormalizationErrorCode code) {
    switch (code) {
        case NormalizationErrorCode::None: return "NONE";
        case NormalizationErrorCode::UNKNOWN_EVENT_TYPE: return "UNKNOWN_EVENT_TYPE";
        case NormalizationErrorCode::AMBIGUOUS_EVENT_TYPE: return "AMBIGUOUS_EVENT_TYPE";
        case NormalizationErrorCode::UNSUPPORTED_EVENT_TYPE: return "UNSUPPORTED_EVENT_TYPE";
        case NormalizationErrorCode::MISSING_EVENT_TYPE: return "MISSING_EVENT_TYPE";
        case NormalizationErrorCode::MISSING_MAPPING_PROFILE: return "MISSING_MAPPING_PROFILE";
        case NormalizationErrorCode::INVALID_MAPPING_PROFILE: return "INVALID_MAPPING_PROFILE";
        case NormalizationErrorCode::UNKNOWN_INSTRUMENT: return "UNKNOWN_INSTRUMENT";
        case NormalizationErrorCode::AMBIGUOUS_INSTRUMENT: return "AMBIGUOUS_INSTRUMENT";
        case NormalizationErrorCode::EXPIRED_INSTRUMENT: return "EXPIRED_INSTRUMENT";
        case NormalizationErrorCode::MISSING_INSTRUMENT_METADATA: return "MISSING_INSTRUMENT_METADATA";
        case NormalizationErrorCode::INVALID_SIDE: return "INVALID_SIDE";
        case NormalizationErrorCode::MISSING_SIDE: return "MISSING_SIDE";
        case NormalizationErrorCode::AMBIGUOUS_SIDE: return "AMBIGUOUS_SIDE";
        case NormalizationErrorCode::INVALID_AGGRESSOR_SIDE: return "INVALID_AGGRESSOR_SIDE";
        case NormalizationErrorCode::INVALID_PRICE: return "INVALID_PRICE";
        case NormalizationErrorCode::MISSING_PRICE: return "MISSING_PRICE";
        case NormalizationErrorCode::NON_FINITE_PRICE: return "NON_FINITE_PRICE";
        case NormalizationErrorCode::NEGATIVE_PRICE_PROHIBITED: return "NEGATIVE_PRICE_PROHIBITED";
        case NormalizationErrorCode::PRICE_OVERFLOW: return "PRICE_OVERFLOW";
        case NormalizationErrorCode::PRICE_PRECISION_EXCEEDED: return "PRICE_PRECISION_EXCEEDED";
        case NormalizationErrorCode::INVALID_TICK_SIZE: return "INVALID_TICK_SIZE";
        case NormalizationErrorCode::PRICE_OFF_TICK_GRID: return "PRICE_OFF_TICK_GRID";
        case NormalizationErrorCode::TICK_CONVERSION_OVERFLOW: return "TICK_CONVERSION_OVERFLOW";
        case NormalizationErrorCode::INVALID_QUANTITY: return "INVALID_QUANTITY";
        case NormalizationErrorCode::MISSING_QUANTITY: return "MISSING_QUANTITY";
        case NormalizationErrorCode::NEGATIVE_QUANTITY: return "NEGATIVE_QUANTITY";
        case NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED: return "ZERO_QUANTITY_PROHIBITED";
        case NormalizationErrorCode::FRACTIONAL_QUANTITY_PROHIBITED: return "FRACTIONAL_QUANTITY_PROHIBITED";
        case NormalizationErrorCode::INVALID_LOT_SIZE: return "INVALID_LOT_SIZE";
        case NormalizationErrorCode::QUANTITY_OFF_LOT_GRID: return "QUANTITY_OFF_LOT_GRID";
        case NormalizationErrorCode::QUANTITY_BELOW_MINIMUM: return "QUANTITY_BELOW_MINIMUM";
        case NormalizationErrorCode::QUANTITY_PRECISION_LOSS: return "QUANTITY_PRECISION_LOSS";
        case NormalizationErrorCode::QUANTITY_OVERFLOW: return "QUANTITY_OVERFLOW";
        case NormalizationErrorCode::MISSING_ORDER_ID: return "MISSING_ORDER_ID";
        case NormalizationErrorCode::AGGREGATE_EVENT_REJECTED: return "AGGREGATE_EVENT_REJECTED";
        case NormalizationErrorCode::INVALID_CANCELLATION_SEMANTICS: return "INVALID_CANCELLATION_SEMANTICS";
        case NormalizationErrorCode::INVALID_MODIFICATION_PAYLOAD: return "INVALID_MODIFICATION_PAYLOAD";
        case NormalizationErrorCode::INVALID_TRADE_CONDITION: return "INVALID_TRADE_CONDITION";
        case NormalizationErrorCode::INVALID_SNAPSHOT_LEVEL: return "INVALID_SNAPSHOT_LEVEL";
        case NormalizationErrorCode::DUPLICATE_SNAPSHOT_LEVEL: return "DUPLICATE_SNAPSHOT_LEVEL";
        case NormalizationErrorCode::EMPTY_SNAPSHOT: return "EMPTY_SNAPSHOT";
        case NormalizationErrorCode::INVARIANT_VIOLATION: return "INVARIANT_VIOLATION";
        case NormalizationErrorCode::MISSING_REQUIRED_FIELD: return "MISSING_REQUIRED_FIELD";
        case NormalizationErrorCode::INVALID_TIMESTAMP: return "INVALID_TIMESTAMP";
        case NormalizationErrorCode::METADATA_VERSION_UNAVAILABLE: return "METADATA_VERSION_UNAVAILABLE";
    }
    return "UNKNOWN_ERROR";
}

struct NormalizationError {
    NormalizationErrorCode code{NormalizationErrorCode::None};
    std::string field;
    std::string message;
    std::string raw_value;
    std::string component;
};

struct NormalizationWarning {
    std::string code;
    std::string field;
    std::string message;
    std::string raw_value;
    std::string component;
};

} // namespace lob::ingestion::event_normalization
