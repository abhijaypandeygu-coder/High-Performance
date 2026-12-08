#include <gtest/gtest.h>

#include "ingestion/validation/engine/schema_validation_engine.hpp"

namespace {

using namespace lob::ingestion::sources;
using namespace lob::ingestion::validation;

RawMarketRecord make_valid_add() {
    RawMarketRecord rec;
    rec.source_id = "csv_01";
    rec.source_instrument_id = "RELIANCE.NS";
    rec.internal_instrument_id = "RELIANCE";
    rec.raw_event_type = "ADD";
    rec.raw_side = "BUY";
    rec.raw_price = "2450.50";
    rec.raw_quantity = "100";
    rec.raw_order_id = "ORD1";
    rec.source_timestamp = 1700000000000000000LL;
    rec.source_timestamp_precision = TimestampPrecision::Nanoseconds;
    rec.source_sequence = 1;
    return rec;
}

class ValidationRulesTest : public ::testing::Test {
protected:
    void SetUp() override {
        cfg_.schema_version = "1.0";
        InstrumentRule reliance;
        reliance.instrument_id = "RELIANCE";
        reliance.tick_size_str = "0.05";
        reliance.lot_size_str = "10";
        reliance.min_price = DecimalValue::parse("1.00").first;
        reliance.max_price = DecimalValue::parse("100000.00").first;
        reliance.max_quantity = DecimalValue::parse("1000000").first;
        registry_.register_instrument_rule(reliance);

        InstrumentRule spread_inst;
        spread_inst.instrument_id = "CALENDAR_SPREAD";
        spread_inst.tick_size_str = "0.01";
        spread_inst.lot_size_str = "0.5";
        spread_inst.require_positive_price = false;
        spread_inst.allow_fractional_quantity = true;
        registry_.register_instrument_rule(spread_inst);
    }

    ValidationConfig cfg_;
    SchemaRegistry registry_;
    SchemaValidationEngine engine_;
};

TEST_F(ValidationRulesTest, AcceptsValidAddOrderAndComputesExactPriceTicks) {
    ValidationContext ctx{cfg_, registry_, "run_1"};
    auto rep = engine_.validate(make_valid_add(), ctx, 0);
    EXPECT_TRUE(rep.is_valid());
    EXPECT_EQ(rep.canonical_event_action, CanonicalEventAction::Add);
    EXPECT_EQ(rep.canonical_side, CanonicalSide::Buy);
    ASSERT_TRUE(rep.calculated_price_ticks.has_value());
    EXPECT_EQ(*rep.calculated_price_ticks, 49010);
}

TEST_F(ValidationRulesTest, CollectsMultipleMissingRequiredFieldsInOnePass) {
    RawMarketRecord rec;
    ValidationContext ctx{cfg_, registry_, "run_1"};
    auto rep = engine_.validate(rec, ctx, 0);
    EXPECT_EQ(rep.status, ValidationStatus::Invalid);
    EXPECT_GE(rep.errors.size(), 4u);
}

TEST_F(ValidationRulesTest, DetectsDataTypeErrorsOverflowAndUnsupportedTimestamp) {
    ValidationContext ctx{cfg_, registry_, "run_1"};

    auto r1 = make_valid_add();
    r1.raw_price = "abc";
    r1.source_timestamp_precision = TimestampPrecision::Unknown;
    auto rep1 = engine_.validate(r1, ctx, 0);
    EXPECT_FALSE(rep1.is_valid());
    EXPECT_GE(rep1.errors.size(), 2u);

    auto r2 = make_valid_add();
    r2.raw_quantity = "99999999999999999999999999";
    auto rep2 = engine_.validate(r2, ctx, 1);
    EXPECT_FALSE(rep2.is_valid());
    EXPECT_EQ(rep2.errors[0].error_code, "TYPE_QUANTITY_OVERFLOW");
}

TEST_F(ValidationRulesTest, EnforcesPricePositivityAndNegativePricePolicy) {
    ValidationContext ctx{cfg_, registry_, "run_1"};

    auto zero_px = make_valid_add();
    zero_px.raw_price = "0.00";
    auto rep_zero = engine_.validate(zero_px, ctx, 0);
    EXPECT_FALSE(rep_zero.is_valid());
    EXPECT_EQ(rep_zero.errors[0].error_code, "PRICE_NOT_POSITIVE");

    auto neg_spread = make_valid_add();
    neg_spread.internal_instrument_id = "CALENDAR_SPREAD";
    neg_spread.raw_price = "-1.25";
    neg_spread.raw_quantity = "2.5";
    auto rep_neg = engine_.validate(neg_spread, ctx, 1);
    EXPECT_TRUE(rep_neg.is_valid());
    ASSERT_TRUE(rep_neg.calculated_price_ticks.has_value());
    EXPECT_EQ(*rep_neg.calculated_price_ticks, -125);
}

TEST_F(ValidationRulesTest, EnforcesTickSizeAndLotSizeAndSnapshotExemption) {
    ValidationContext ctx{cfg_, registry_, "run_1"};

    auto bad_tick = make_valid_add();
    bad_tick.raw_price = "2450.53";
    auto rep_tick = engine_.validate(bad_tick, ctx, 0);
    EXPECT_FALSE(rep_tick.is_valid());
    EXPECT_EQ(rep_tick.errors[0].error_code, "TICK_SIZE_MISALIGNED");

    auto bad_lot = make_valid_add();
    bad_lot.raw_quantity = "15";
    auto rep_lot = engine_.validate(bad_lot, ctx, 1);
    EXPECT_FALSE(rep_lot.is_valid());
    EXPECT_EQ(rep_lot.errors[0].error_code, "LOT_SIZE_MISALIGNED");

    auto snap = make_valid_add();
    snap.raw_event_type = "SNAPSHOT";
    snap.raw_quantity = "15"; // Aggregate depth not constrained to order lot size
    auto rep_snap = engine_.validate(snap, ctx, 2);
    EXPECT_TRUE(rep_snap.is_valid());
}

TEST_F(ValidationRulesTest, ResolvesSourceAliasesAndCrossFieldCancelAndReviewPolicy) {
    ASSERT_TRUE(registry_.register_event_alias("csv_01", "NEW", "ADD").ok());
    ASSERT_TRUE(registry_.register_side_alias("csv_01", "1", CanonicalSide::Buy).ok());

    ValidationContext ctx{cfg_, registry_, "run_1"};
    auto aliased = make_valid_add();
    aliased.raw_event_type = "NEW";
    aliased.raw_side = "1";
    EXPECT_TRUE(engine_.validate(aliased, ctx, 0).is_valid());

    auto bad_cancel = make_valid_add();
    bad_cancel.raw_event_type = "CANCEL";
    bad_cancel.raw_order_id.reset();
    bad_cancel.raw_price.clear();
    bad_cancel.raw_side.clear();
    auto rep_cancel = engine_.validate(bad_cancel, ctx, 1);
    EXPECT_FALSE(rep_cancel.is_valid());

    cfg_.policies.unknown_event_action = PolicyAction::RequiresReview;
    auto unknown_ev = make_valid_add();
    unknown_ev.raw_event_type = "EXOTIC_AUCTION";
    auto rep_rev = engine_.validate(unknown_ev, ctx, 2);
    EXPECT_EQ(rep_rev.status, ValidationStatus::RequiresReview);
}

} // namespace
