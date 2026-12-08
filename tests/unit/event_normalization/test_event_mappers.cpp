#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "ingestion/event_normalization/add_order_mapper.hpp"
#include "ingestion/event_normalization/cancel_order_mapper.hpp"
#include "ingestion/event_normalization/depth_snapshot_mapper.hpp"
#include "ingestion/event_normalization/event_type_mapper.hpp"
#include "ingestion/event_normalization/modify_order_mapper.hpp"
#include "ingestion/event_normalization/normalized_event_validator.hpp"
#include "ingestion/event_normalization/trade_event_mapper.hpp"

namespace lob::ingestion::event_normalization {
namespace {

InstrumentReference make_equity_instrument() {
    InstrumentReference inst;
    inst.instrument_id = "NSE:RELIANCE";
    inst.venue_id = "NSE";
    inst.symbol = "RELIANCE";
    inst.asset_class = "EQUITY";
    inst.instrument_type = "SPOT";
    inst.currency = "INR";
    inst.tick_size_str = "0.05";
    inst.tick_size = validation::DecimalValue{5, 2, false};
    inst.quantity_unit = "shares";
    inst.quantity_scale = 0;
    inst.lot_size_str = "1";
    inst.lot_size = validation::DecimalValue{1, 0, false};
    inst.minimum_quantity_increment = 1;
    inst.require_positive_price = true;
    inst.allow_fractional_quantity = false;
    inst.metadata_version = "1.0.0";
    return inst;
}

MappingProfile make_default_profile() {
    MappingProfile profile;
    profile.profile_id = "test_l3_profile";
    profile.version = "1.0.0";
    profile.source_id = "test_source";
    profile.case_insensitive_matching = true;
    profile.allow_aggregate_add_orders = false;
    profile.is_l3_feed = true;

    profile.event_actions = {
        {"ADD", CanonicalEventType::AddOrder},
        {"NEW", CanonicalEventType::AddOrder},
        {"CANCEL", CanonicalEventType::CancelOrder},
        {"DELETE", CanonicalEventType::CancelOrder},
        {"REDUCE", CanonicalEventType::CancelOrder},
        {"MODIFY", CanonicalEventType::ModifyOrder},
        {"REPLACE", CanonicalEventType::ModifyOrder},
        {"TRADE", CanonicalEventType::Trade},
        {"SNAPSHOT", CanonicalEventType::DepthSnapshot},
        {"DEPTH_UPDATE", CanonicalEventType::DepthSnapshot}
    };
    profile.side_mapping = {
        {"BUY", CanonicalSide::Buy},
        {"B", CanonicalSide::Buy},
        {"SELL", CanonicalSide::Sell},
        {"S", CanonicalSide::Sell}
    };
    profile.book_side_mapping = {
        {"BID", CanonicalSide::Buy},
        {"BUY", CanonicalSide::Buy},
        {"ASK", CanonicalSide::Sell},
        {"SELL", CanonicalSide::Sell}
    };
    profile.aggressor_side_mapping = {
        {"BUY", AggressorSide::BuyerInitiated},
        {"B", AggressorSide::BuyerInitiated},
        {"SELL", AggressorSide::SellerInitiated},
        {"S", AggressorSide::SellerInitiated},
        {"UNKNOWN", AggressorSide::Unknown}
    };
    profile.trade_condition_mapping = {
        {"REGULAR", TradeCondition::Regular},
        {"AUCTION", TradeCondition::Auction},
        {"CROSS", TradeCondition::Cross},
        {"BLOCK", TradeCondition::Block},
        {"CORRECTION", TradeCondition::Correction},
        {"CANCELLATION", TradeCondition::Cancellation},
        {"BUST", TradeCondition::Cancellation}
    };
    profile.cancellation_semantics_mapping = {
        {"FULL", CancellationSemantics::Full},
        {"DELETE", CancellationSemantics::Full},
        {"PARTIAL", CancellationSemantics::Partial},
        {"REDUCE", CancellationSemantics::Partial},
        {"LEVEL_REDUCTION", CancellationSemantics::LevelReduction}
    };
    profile.modification_semantics_mapping = {
        {"IN_PLACE", ModificationSemantics::InPlace},
        {"CANCEL_REPLACE", ModificationSemantics::CancelReplace},
        {"PRIORITY_LOSING", ModificationSemantics::PriorityLosing},
        {"REPLACE", ModificationSemantics::CancelReplace}
    };

    profile.price_config.representation = PriceRepresentation::DecimalString;
    profile.price_config.policy = ConversionPolicy::StrictGrid;
    profile.quantity_config.representation = QuantityRepresentation::Integer;
    profile.quantity_config.policy = ConversionPolicy::StrictGrid;
    profile.quantity_config.allow_zero_quantity_on_cancel = true;
    return profile;
}

bool has_error_code(const std::vector<NormalizationError>& errors, NormalizationErrorCode code) {
    for (const auto& err : errors) {
        if (err.code == code) {
            return true;
        }
    }
    return false;
}

// ============================================================================
// EventTypeMapper Tests
// ============================================================================

TEST(EventTypeMapperTest, MapsKnownActionsCaseInsensitively) {
    const auto profile = make_default_profile();

    const auto add_res = EventTypeMapper::map("add", profile);
    ASSERT_TRUE(add_res.ok);
    EXPECT_EQ(add_res.event_type, CanonicalEventType::AddOrder);

    const auto trade_res = EventTypeMapper::map("  Trade  ", profile);
    ASSERT_TRUE(trade_res.ok);
    EXPECT_EQ(trade_res.event_type, CanonicalEventType::Trade);

    const auto snap_res = EventTypeMapper::map("DEPTH_UPDATE", profile);
    ASSERT_TRUE(snap_res.ok);
    EXPECT_EQ(snap_res.event_type, CanonicalEventType::DepthSnapshot);
}

TEST(EventTypeMapperTest, RejectsMissingUnknownUnsupportedAndAmbiguousActions) {
    auto profile = make_default_profile();

    const auto missing = EventTypeMapper::map("   ", profile);
    EXPECT_FALSE(missing.ok);
    ASSERT_TRUE(missing.error.has_value());
    EXPECT_EQ(missing.error->code, NormalizationErrorCode::MISSING_EVENT_TYPE);

    const auto unknown = EventTypeMapper::map("HEARTBEAT", profile);
    EXPECT_FALSE(unknown.ok);
    ASSERT_TRUE(unknown.error.has_value());
    EXPECT_EQ(unknown.error->code, NormalizationErrorCode::UNKNOWN_EVENT_TYPE);

    profile.event_actions["NOOP"] = CanonicalEventType::Unknown;
    const auto unsupported = EventTypeMapper::map("NOOP", profile);
    EXPECT_FALSE(unsupported.ok);
    ASSERT_TRUE(unsupported.error.has_value());
    EXPECT_EQ(unsupported.error->code, NormalizationErrorCode::UNSUPPORTED_EVENT_TYPE);

    // Ambiguous case-insensitive collision
    profile.event_actions["dup"] = CanonicalEventType::AddOrder;
    profile.event_actions["DUP"] = CanonicalEventType::CancelOrder;
    const auto ambiguous = EventTypeMapper::map("Dup", profile);
    EXPECT_FALSE(ambiguous.ok);
    ASSERT_TRUE(ambiguous.error.has_value());
    EXPECT_EQ(ambiguous.error->code, NormalizationErrorCode::AMBIGUOUS_EVENT_TYPE);
}

TEST(EventTypeMapperTest, MapsRecordFromCustomMetadataField) {
    auto profile = make_default_profile();
    profile.fields.event_type_field = "action_code";

    sources::RawMarketRecord rec;
    rec.raw_event_type = "IGNORED";
    rec.source_metadata = R"({"action_code": "MODIFY"})";

    const auto res = EventTypeMapper::map_record(rec, profile);
    ASSERT_TRUE(res.ok);
    EXPECT_EQ(res.event_type, CanonicalEventType::ModifyOrder);
}

// ============================================================================
// AddOrderMapper Tests
// ============================================================================

TEST(AddOrderMapperTest, MapsValidIndividualAddOrder) {
    const auto inst = make_equity_instrument();
    const auto profile = make_default_profile();

    sources::RawMarketRecord rec;
    rec.raw_event_type = "ADD";
    rec.raw_order_id = "ORD-1001";
    rec.raw_side = "BUY";
    rec.raw_price = "2500.05";
    rec.raw_quantity = "100";
    rec.source_metadata = R"({"order_type": "LIMIT", "time_in_force": "DAY"})";

    const auto res = AddOrderMapper::map(rec, inst, profile);
    ASSERT_TRUE(res.ok);
    EXPECT_EQ(res.event.order_id, "ORD-1001");
    EXPECT_EQ(res.event.side, CanonicalSide::Buy);
    EXPECT_EQ(res.event.price_ticks, 50001);
    EXPECT_EQ(res.event.quantity_units, 100);
    EXPECT_FALSE(res.event.is_aggregate);
    EXPECT_EQ(res.event.order_type, "LIMIT");
    EXPECT_EQ(res.event.time_in_force, "DAY");
}

TEST(AddOrderMapperTest, RejectsAggregateUpdateUnlessExplicitlyPermitted) {
    const auto inst = make_equity_instrument();
    auto profile = make_default_profile();

    sources::RawMarketRecord rec;
    rec.raw_event_type = "ADD";
    rec.raw_side = "BID";
    rec.raw_price = "100.00";
    rec.raw_quantity = "500";
    rec.source_metadata = R"({"is_aggregate": true})";

    const auto rejected = AddOrderMapper::map(rec, inst, profile);
    EXPECT_FALSE(rejected.ok);
    EXPECT_TRUE(has_error_code(rejected.errors, NormalizationErrorCode::AGGREGATE_EVENT_REJECTED));

    profile.allow_aggregate_add_orders = true;
    const auto allowed = AddOrderMapper::map(rec, inst, profile);
    ASSERT_TRUE(allowed.ok);
    EXPECT_TRUE(allowed.event.is_aggregate);
    EXPECT_TRUE(allowed.event.order_id.empty());
    EXPECT_EQ(allowed.event.side, CanonicalSide::Buy);
    EXPECT_EQ(allowed.event.price_ticks, 2000);
    EXPECT_EQ(allowed.event.quantity_units, 500);
}

TEST(AddOrderMapperTest, RejectsMissingOrderIdInvalidSideAndOffGridPrice) {
    const auto inst = make_equity_instrument();
    const auto profile = make_default_profile();

    sources::RawMarketRecord rec;
    rec.raw_event_type = "ADD";
    rec.raw_side = "INVALID";
    rec.raw_price = "100.03"; // Off 0.05 tick grid
    rec.raw_quantity = "0";

    const auto res = AddOrderMapper::map(rec, inst, profile);
    EXPECT_FALSE(res.ok);
    EXPECT_TRUE(has_error_code(res.errors, NormalizationErrorCode::MISSING_ORDER_ID));
    EXPECT_TRUE(has_error_code(res.errors, NormalizationErrorCode::INVALID_SIDE));
    EXPECT_TRUE(has_error_code(res.errors, NormalizationErrorCode::PRICE_OFF_TICK_GRID));
    EXPECT_TRUE(has_error_code(res.errors, NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED));
}

// ============================================================================
// CancelOrderMapper Tests
// ============================================================================

TEST(CancelOrderMapperTest, DistinguishesFullPartialLevelReductionAndUnknownSemantics) {
    const auto inst = make_equity_instrument();
    const auto profile = make_default_profile();

    // Full cancel
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "DELETE";
        rec.raw_order_id = "ORD-1";
        rec.raw_side = "SELL";
        const auto res = CancelOrderMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.event.semantics, CancellationSemantics::Full);
        EXPECT_EQ(res.event.order_id, "ORD-1");
        EXPECT_EQ(res.event.side, CanonicalSide::Sell);
    }

    // Partial cancel with canceled & remaining quantities
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "CANCEL";
        rec.raw_order_id = "ORD-2";
        rec.raw_quantity = "40";
        rec.source_metadata = R"({"cancel_semantics": "PARTIAL", "remaining_quantity": "60"})";
        const auto res = CancelOrderMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.event.semantics, CancellationSemantics::Partial);
        EXPECT_EQ(res.event.canceled_quantity_units, 40);
        EXPECT_EQ(res.event.remaining_quantity_units, 60);
    }

    // LevelReduction (order_id optional; side, price, quantity required)
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "CANCEL";
        rec.raw_side = "BID";
        rec.raw_price = "100.10";
        rec.raw_quantity = "250";
        rec.source_metadata = R"({"cancel_semantics": "LEVEL_REDUCTION"})";
        const auto res = CancelOrderMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.event.semantics, CancellationSemantics::LevelReduction);
        EXPECT_FALSE(res.event.order_id.has_value());
        EXPECT_EQ(res.event.side, CanonicalSide::Buy);
        EXPECT_EQ(res.event.price_ticks, 2002);
        EXPECT_EQ(res.event.canceled_quantity_units, 250);
    }

    // Unknown semantics preserved when not specified
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "CANCEL";
        rec.raw_order_id = "ORD-3";
        const auto res = CancelOrderMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.event.semantics, CancellationSemantics::Unknown);
    }
}

TEST(CancelOrderMapperTest, RejectsMissingOrderIdAndInconsistentSemantics) {
    const auto inst = make_equity_instrument();
    const auto profile = make_default_profile();

    sources::RawMarketRecord no_id;
    no_id.raw_event_type = "DELETE";
    const auto res1 = CancelOrderMapper::map(no_id, inst, profile);
    EXPECT_FALSE(res1.ok);
    EXPECT_TRUE(has_error_code(res1.errors, NormalizationErrorCode::MISSING_ORDER_ID));

    sources::RawMarketRecord bad_full;
    bad_full.raw_event_type = "DELETE";
    bad_full.raw_order_id = "ORD-9";
    bad_full.source_metadata = R"({"cancel_semantics": "FULL", "remaining_quantity": "10"})";
    const auto res2 = CancelOrderMapper::map(bad_full, inst, profile);
    EXPECT_FALSE(res2.ok);
    EXPECT_TRUE(has_error_code(res2.errors, NormalizationErrorCode::INVALID_CANCELLATION_SEMANTICS));
}

// ============================================================================
// ModifyOrderMapper Tests
// ============================================================================

TEST(ModifyOrderMapperTest, ClassifiesModificationsAndNeverFabricatesPreviousValues) {
    const auto inst = make_equity_instrument();
    const auto profile = make_default_profile();

    // PriceOnly without previous values
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "MODIFY";
        rec.raw_order_id = "ORD-10";
        rec.raw_price = "101.00";
        rec.source_metadata = R"({"modify_semantics": "PRIORITY_LOSING"})";
        const auto res = ModifyOrderMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.event.modification_type, ModificationType::PriceOnly);
        EXPECT_EQ(res.event.semantics, ModificationSemantics::PriorityLosing);
        EXPECT_EQ(res.event.new_price_ticks, 2020);
        EXPECT_FALSE(res.event.new_quantity_units.has_value());
        EXPECT_FALSE(res.event.previous_price_ticks.has_value());
        EXPECT_FALSE(res.event.previous_quantity_units.has_value());
    }

    // QuantityOnly
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "MODIFY";
        rec.raw_order_id = "ORD-11";
        rec.raw_quantity = "50";
        rec.source_metadata = R"({"modify_semantics": "IN_PLACE"})";
        const auto res = ModifyOrderMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.event.modification_type, ModificationType::QuantityOnly);
        EXPECT_EQ(res.event.semantics, ModificationSemantics::InPlace);
        EXPECT_EQ(res.event.new_quantity_units, 50);
        EXPECT_FALSE(res.event.previous_quantity_units.has_value());
    }

    // PriceAndQuantity with explicit previous values
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "REPLACE";
        rec.raw_order_id = "ORD-12";
        rec.raw_price = "102.00";
        rec.raw_quantity = "75";
        rec.source_metadata = R"({"previous_price": "101.50", "previous_quantity": "100", "new_order_id": "ORD-12B"})";
        const auto res = ModifyOrderMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.event.modification_type, ModificationType::PriceAndQuantity);
        EXPECT_EQ(res.event.semantics, ModificationSemantics::CancelReplace);
        EXPECT_EQ(res.event.previous_price_ticks, 2030);
        EXPECT_EQ(res.event.previous_quantity_units, 100);
        EXPECT_EQ(res.event.new_order_id, "ORD-12B");
    }

    // Reject empty modify payload
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "MODIFY";
        rec.raw_order_id = "ORD-13";
        const auto res = ModifyOrderMapper::map(rec, inst, profile);
        EXPECT_FALSE(res.ok);
        EXPECT_TRUE(has_error_code(res.errors, NormalizationErrorCode::INVALID_MODIFICATION_PAYLOAD));
    }
}

// ============================================================================
// TradeEventMapper Tests
// ============================================================================

TEST(TradeEventMapperTest, MapsRegularTradeAndPreservesUnknownAggressorWithoutInference) {
    const auto inst = make_equity_instrument();
    const auto profile = make_default_profile();

    // Explicit buyer-initiated trade
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "TRADE";
        rec.raw_price = "500.00";
        rec.raw_quantity = "25";
        rec.source_metadata = R"({"trade_id": "T-1", "aggressor_side": "BUY", "trade_condition": "REGULAR"})";
        const auto res = TradeEventMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.event.trade_id, "T-1");
        EXPECT_EQ(res.event.price_ticks, 10000);
        EXPECT_EQ(res.event.quantity_units, 25);
        EXPECT_EQ(res.event.aggressor_side, AggressorSide::BuyerInitiated);
        EXPECT_EQ(res.event.condition, TradeCondition::Regular);
        EXPECT_FALSE(res.event.is_correction_or_cancellation);
    }

    // Missing aggressor must remain Unknown (never inferred)
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "TRADE";
        rec.raw_price = "500.50";
        rec.raw_quantity = "10";
        const auto res = TradeEventMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.event.aggressor_side, AggressorSide::Unknown);
        EXPECT_EQ(res.event.condition, TradeCondition::Regular);
    }
}

TEST(TradeEventMapperTest, PreservesCorrectionAndCancellationSemantics) {
    const auto inst = make_equity_instrument();
    const auto profile = make_default_profile();

    // Trade correction with original_trade_id
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "TRADE";
        rec.raw_price = "500.25";
        rec.raw_quantity = "25";
        rec.source_metadata = R"({"trade_id": "T-2", "trade_condition": "CORRECTION", "original_trade_id": "T-1"})";
        const auto res = TradeEventMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.event.condition, TradeCondition::Correction);
        EXPECT_TRUE(res.event.is_correction_or_cancellation);
        EXPECT_EQ(res.event.original_trade_id, "T-1");
        EXPECT_TRUE(res.warnings.empty());
    }

    // Trade bust / cancellation without original_trade_id produces warning, never Regular
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "TRADE";
        rec.raw_price = "500.25";
        rec.raw_quantity = "25";
        rec.source_metadata = R"({"trade_condition": "BUST"})";
        const auto res = TradeEventMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.event.condition, TradeCondition::Cancellation);
        EXPECT_TRUE(res.event.is_correction_or_cancellation);
        EXPECT_FALSE(res.warnings.empty());
    }

    // Invalid trade condition rejected
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "TRADE";
        rec.raw_price = "500.25";
        rec.raw_quantity = "25";
        rec.source_metadata = R"({"trade_condition": "BOGUS_COND"})";
        const auto res = TradeEventMapper::map(rec, inst, profile);
        EXPECT_FALSE(res.ok);
        EXPECT_TRUE(has_error_code(res.errors, NormalizationErrorCode::INVALID_TRADE_CONDITION));
    }
}

// ============================================================================
// DepthSnapshotMapper Tests
// ============================================================================

TEST(DepthSnapshotMapperTest, MapsL2SnapshotWithoutManufacturingOrderIds) {
    const auto inst = make_equity_instrument();
    auto profile = make_default_profile();
    profile.is_l3_feed = false;

    sources::RawMarketRecord rec;
    rec.raw_event_type = "SNAPSHOT";
    rec.source_sequence = 42;
    rec.source_metadata = R"({
        "snapshot_type": "FULL_DEPTH",
        "snapshot_completeness": "COMPLETE",
        "depth_levels": 2,
        "bids": [["100.00", "500", 3], ["99.95", "300", 2]],
        "asks": [{"price": "100.05", "quantity": "400", "order_count": 4}]
    })";

    const auto res = DepthSnapshotMapper::map(rec, inst, profile);
    ASSERT_TRUE(res.ok);
    EXPECT_FALSE(res.event.is_l3);
    EXPECT_EQ(res.event.snapshot_type, SnapshotType::FullDepth);
    EXPECT_EQ(res.event.completeness, SnapshotCompleteness::Complete);
    EXPECT_EQ(res.event.snapshot_sequence, 42U);
    EXPECT_EQ(res.event.depth_levels, 2U);
    ASSERT_EQ(res.event.bids.size(), 2U);
    ASSERT_EQ(res.event.asks.size(), 1U);
    EXPECT_EQ(res.event.bids[0].price_ticks, 2000);
    EXPECT_EQ(res.event.bids[0].quantity_units, 500);
    EXPECT_EQ(res.event.bids[0].order_count, 3U);
    EXPECT_FALSE(res.event.bids[0].order_id.has_value());
    EXPECT_FALSE(res.event.asks[0].order_id.has_value());
}

TEST(DepthSnapshotMapperTest, MapsL3SnapshotAllowsSamePriceDistinctOrdersAndRejectsDuplicates) {
    const auto inst = make_equity_instrument();
    const auto profile = make_default_profile(); // is_l3_feed = true

    // Valid L3 with two orders at the same price level
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "SNAPSHOT";
        rec.source_metadata = R"({
            "snapshot_type": "PARTIAL_DEPTH",
            "bids": [
                {"price": "100.00", "quantity": "100", "order_id": "B1"},
                {"price": "100.00", "quantity": "200", "order_id": "B2"}
            ],
            "asks": [
                {"price": "100.05", "quantity": "150", "order_id": "A1"}
            ]
        })";
        const auto res = DepthSnapshotMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_TRUE(res.event.is_l3);
        EXPECT_EQ(res.event.completeness, SnapshotCompleteness::Partial);
        ASSERT_EQ(res.event.bids.size(), 2U);
        EXPECT_EQ(res.event.bids[0].order_id, "B1");
        EXPECT_EQ(res.event.bids[1].order_id, "B2");
    }

    // Duplicate order_id in L3 rejected
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "SNAPSHOT";
        rec.source_metadata = R"({
            "bids": [
                {"price": "100.00", "quantity": "100", "order_id": "B1"},
                {"price": "99.95", "quantity": "200", "order_id": "B1"}
            ]
        })";
        const auto res = DepthSnapshotMapper::map(rec, inst, profile);
        EXPECT_FALSE(res.ok);
        EXPECT_TRUE(has_error_code(res.errors, NormalizationErrorCode::DUPLICATE_SNAPSHOT_LEVEL));
    }
}

TEST(DepthSnapshotMapperTest, RejectsEmptyAndDuplicateL2Levels) {
    const auto inst = make_equity_instrument();
    auto profile = make_default_profile();
    profile.is_l3_feed = false;

    // Empty snapshot rejected by default
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "SNAPSHOT";
        rec.source_metadata = R"({"bids": [], "asks": []})";
        const auto res = DepthSnapshotMapper::map(rec, inst, profile);
        EXPECT_FALSE(res.ok);
        EXPECT_TRUE(has_error_code(res.errors, NormalizationErrorCode::EMPTY_SNAPSHOT));
    }

    // Duplicate price level in L2 rejected
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "SNAPSHOT";
        rec.source_metadata = R"({
            "bids": [["100.00", "100"], ["100.00", "200"]]
        })";
        const auto res = DepthSnapshotMapper::map(rec, inst, profile);
        EXPECT_FALSE(res.ok);
        EXPECT_TRUE(has_error_code(res.errors, NormalizationErrorCode::DUPLICATE_SNAPSHOT_LEVEL));
    }

    // Zero quantity allowed on IncrementalUpdate, rejected on FullDepth
    {
        sources::RawMarketRecord rec;
        rec.raw_event_type = "DEPTH_UPDATE";
        rec.source_metadata = R"({
            "snapshot_type": "INCREMENTAL_UPDATE",
            "bids": [["100.00", "0"]]
        })";
        const auto res = DepthSnapshotMapper::map(rec, inst, profile);
        ASSERT_TRUE(res.ok);
        EXPECT_EQ(res.event.bids[0].quantity_units, 0);
    }
}

// ============================================================================
// NormalizedEventValidator Tests
// ============================================================================

TEST(NormalizedEventValidatorTest, ValidatesInvariantsAndCatchesViolations) {
    const auto inst = make_equity_instrument();
    const auto profile = make_default_profile();

    // Valid event
    NormalizedMarketEvent ev;
    ev.event_id = "EVT-1";
    ev.instrument_id = inst.instrument_id;
    ev.venue_id = inst.venue_id;
    ev.symbol = inst.symbol;
    ev.event_type = CanonicalEventType::AddOrder;
    ev.primary_event_time_ns = 1700000000000000000LL;
    ev.source.source_id = "test_source";
    AddOrderEvent add;
    add.order_id = "ORD-1";
    add.side = CanonicalSide::Buy;
    add.price_ticks = 2000;
    add.quantity_units = 100;
    ev.payload = add;

    const auto ok_res = NormalizedEventValidator::validate(ev, &inst, &profile);
    EXPECT_TRUE(ok_res.ok);
    EXPECT_TRUE(ok_res.errors.empty());

    // Payload/event_type mismatch
    ev.event_type = CanonicalEventType::Trade;
    const auto mismatch_res = NormalizedEventValidator::validate(ev, &inst, &profile);
    EXPECT_FALSE(mismatch_res.ok);
    EXPECT_TRUE(has_error_code(mismatch_res.errors, NormalizationErrorCode::INVARIANT_VIOLATION));

    // L2 snapshot with manufactured order_id
    DepthSnapshotEvent bad_l2;
    bad_l2.is_l3 = false;
    bad_l2.snapshot_type = SnapshotType::FullDepth;
    PriceLevel lvl;
    lvl.price_ticks = 2000;
    lvl.quantity_units = 100;
    lvl.order_id = "MANUFACTURED-ID";
    bad_l2.bids.push_back(lvl);

    const auto l2_res = NormalizedEventValidator::validate_payload(
        CanonicalEventType::DepthSnapshot, bad_l2, &inst, &profile);
    EXPECT_FALSE(l2_res.ok);
    EXPECT_TRUE(has_error_code(l2_res.errors, NormalizationErrorCode::INVARIANT_VIOLATION));

    // Trade correction mislabeled as Regular
    TradeEvent bad_trade;
    bad_trade.price_ticks = 2000;
    bad_trade.quantity_units = 10;
    bad_trade.condition = TradeCondition::Regular;
    bad_trade.is_correction_or_cancellation = true;

    const auto trade_res = NormalizedEventValidator::validate_payload(
        CanonicalEventType::Trade, bad_trade, &inst, &profile);
    EXPECT_FALSE(trade_res.ok);
    EXPECT_TRUE(has_error_code(trade_res.errors, NormalizationErrorCode::INVARIANT_VIOLATION));
}

} // namespace
} // namespace lob::ingestion::event_normalization
