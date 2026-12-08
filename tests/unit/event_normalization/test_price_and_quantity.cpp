#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <limits>
#include <string>

#include "ingestion/event_normalization/price_normalizer.hpp"
#include "ingestion/event_normalization/price_tick_converter.hpp"
#include "ingestion/event_normalization/quantity_unit_converter.hpp"

namespace lob::ingestion::event_normalization {
namespace {

InstrumentReference make_equity_instrument() {
    InstrumentReference ref;
    ref.instrument_id = "NASDAQ:AAPL";
    ref.venue_id = "NASDAQ";
    ref.symbol = "AAPL";
    ref.asset_class = "EQUITY";
    ref.instrument_type = "STOCK";
    ref.currency = "USD";
    ref.tick_size_str = "0.01";
    ref.tick_size = validation::DecimalValue{1, 2, false};
    ref.quantity_unit = "shares";
    ref.quantity_scale = 0;
    ref.lot_size_str = "1";
    ref.lot_size = validation::DecimalValue{1, 0, false};
    ref.minimum_quantity_increment = 1;
    ref.contract_multiplier_str = "1";
    ref.contract_multiplier = validation::DecimalValue{1, 0, false};
    ref.require_positive_price = true;
    ref.allow_fractional_quantity = false;
    return ref;
}

InstrumentReference make_futures_instrument() {
    InstrumentReference ref;
    ref.instrument_id = "CME:ESZ26";
    ref.venue_id = "CME";
    ref.symbol = "ESZ26";
    ref.asset_class = "FUTURES";
    ref.instrument_type = "INDEX_FUTURE";
    ref.currency = "USD";
    ref.tick_size_str = "0.25";
    ref.tick_size = validation::DecimalValue{25, 2, false};
    ref.quantity_unit = "contracts";
    ref.quantity_scale = 0;
    ref.lot_size_str = "1";
    ref.lot_size = validation::DecimalValue{1, 0, false};
    ref.minimum_quantity_increment = 1;
    ref.contract_multiplier_str = "50";
    ref.contract_multiplier = validation::DecimalValue{50, 0, false};
    ref.require_positive_price = true;
    ref.allow_fractional_quantity = false;
    return ref;
}

InstrumentReference make_crypto_instrument() {
    InstrumentReference ref;
    ref.instrument_id = "BINANCE:BTCUSDT";
    ref.venue_id = "BINANCE";
    ref.symbol = "BTCUSDT";
    ref.asset_class = "CRYPTO";
    ref.instrument_type = "SPOT";
    ref.currency = "USDT";
    ref.tick_size_str = "0.00000001";
    ref.tick_size = validation::DecimalValue{1, 8, false};
    ref.quantity_unit = "BTC";
    ref.quantity_scale = 8;
    ref.lot_size_str = "0.0001";
    ref.lot_size = validation::DecimalValue{1, 4, false};
    ref.minimum_quantity_increment = 10000; // 0.0001 BTC at scale 8
    ref.contract_multiplier_str = "1";
    ref.contract_multiplier = validation::DecimalValue{1, 0, false};
    ref.require_positive_price = true;
    ref.allow_fractional_quantity = true;
    return ref;
}

InstrumentReference make_spread_instrument() {
    InstrumentReference ref = make_futures_instrument();
    ref.instrument_id = "CME:CL-SPREAD";
    ref.symbol = "CL-SPREAD";
    ref.require_positive_price = false;
    return ref;
}

// ============================================================================
// PriceNormalizer Tests
// ============================================================================

TEST(PriceNormalizerTest, DecimalStringValidPreservesValueAndScale) {
    PriceFieldConfig cfg;
    cfg.representation = PriceRepresentation::DecimalString;

    const auto res = PriceNormalizer::normalize("  182.5000  ", cfg);
    ASSERT_TRUE(res.ok);
    EXPECT_EQ(res.value.mantissa, 1825000);
    EXPECT_EQ(res.value.scale, 4);
    EXPECT_FALSE(res.value.is_negative);
    EXPECT_EQ(res.original_value, "  182.5000  ");
    EXPECT_EQ(res.original_scale, 4);
    EXPECT_EQ(res.representation, PriceRepresentation::DecimalString);
}

TEST(PriceNormalizerTest, DecimalStringRejectsEmptyInvalidNonFiniteOverflowPrecisionNegative) {
    PriceFieldConfig cfg;
    cfg.representation = PriceRepresentation::DecimalString;
    cfg.max_decimal_places = 4;
    cfg.allow_negative_prices = false;

    auto r_empty = PriceNormalizer::normalize("   ", cfg);
    EXPECT_FALSE(r_empty.ok);
    ASSERT_TRUE(r_empty.error.has_value());
    EXPECT_EQ(r_empty.error->code, NormalizationErrorCode::MISSING_PRICE);

    auto r_nan = PriceNormalizer::normalize("NaN", cfg);
    EXPECT_FALSE(r_nan.ok);
    EXPECT_EQ(r_nan.error->code, NormalizationErrorCode::NON_FINITE_PRICE);

    auto r_inf = PriceNormalizer::normalize("-Infinity", cfg);
    EXPECT_FALSE(r_inf.ok);
    EXPECT_EQ(r_inf.error->code, NormalizationErrorCode::NON_FINITE_PRICE);

    auto r_bad = PriceNormalizer::normalize("12.34.56", cfg);
    EXPECT_FALSE(r_bad.ok);
    EXPECT_EQ(r_bad.error->code, NormalizationErrorCode::INVALID_PRICE);

    auto r_prec = PriceNormalizer::normalize("100.12345", cfg);
    EXPECT_FALSE(r_prec.ok);
    EXPECT_EQ(r_prec.error->code, NormalizationErrorCode::PRICE_PRECISION_EXCEEDED);

    auto r_neg = PriceNormalizer::normalize("-10.50", cfg);
    EXPECT_FALSE(r_neg.ok);
    EXPECT_EQ(r_neg.error->code, NormalizationErrorCode::NEGATIVE_PRICE_PROHIBITED);

    auto r_ovf = PriceNormalizer::normalize("99999999999999999999", cfg);
    EXPECT_FALSE(r_ovf.ok);
    EXPECT_EQ(r_ovf.error->code, NormalizationErrorCode::PRICE_OVERFLOW);

    cfg.allow_negative_prices = true;
    auto r_neg_ok = PriceNormalizer::normalize("-10.50", cfg);
    ASSERT_TRUE(r_neg_ok.ok);
    EXPECT_EQ(r_neg_ok.value.mantissa, -1050);
    EXPECT_EQ(r_neg_ok.value.scale, 2);
    EXPECT_TRUE(r_neg_ok.value.is_negative);
}

TEST(PriceNormalizerTest, IntegerRepresentation) {
    PriceFieldConfig cfg;
    cfg.representation = PriceRepresentation::Integer;

    auto r_ok = PriceNormalizer::normalize("4250", cfg);
    ASSERT_TRUE(r_ok.ok);
    EXPECT_EQ(r_ok.value.mantissa, 4250);
    EXPECT_EQ(r_ok.value.scale, 0);

    auto r_dec = PriceNormalizer::normalize("4250.5", cfg);
    EXPECT_FALSE(r_dec.ok);
    EXPECT_EQ(r_dec.error->code, NormalizationErrorCode::INVALID_PRICE);

    auto r_int = PriceNormalizer::normalize_integer(1500, cfg);
    ASSERT_TRUE(r_int.ok);
    EXPECT_EQ(r_int.value.mantissa, 1500);
    EXPECT_EQ(r_int.original_scale, 0);

    auto r_int_ovf = PriceNormalizer::normalize_integer(std::numeric_limits<std::int64_t>::max(), cfg);
    EXPECT_FALSE(r_int_ovf.ok);
    EXPECT_EQ(r_int_ovf.error->code, NormalizationErrorCode::PRICE_OVERFLOW);
}

TEST(PriceNormalizerTest, ScaledIntegerAndFixedPointRepresentations) {
    PriceFieldConfig cfg;
    cfg.representation = PriceRepresentation::ScaledInteger;
    cfg.scale = 4;

    auto r_scaled = PriceNormalizer::normalize("1825000", cfg);
    ASSERT_TRUE(r_scaled.ok);
    EXPECT_EQ(r_scaled.value.mantissa, 1825000);
    EXPECT_EQ(r_scaled.value.scale, 4);
    EXPECT_EQ(r_scaled.original_scale, 4);

    auto r_scaled_i64 = PriceNormalizer::normalize_scaled_integer(125, -2, cfg);
    ASSERT_TRUE(r_scaled_i64.ok);
    EXPECT_EQ(r_scaled_i64.value.mantissa, 12500);
    EXPECT_EQ(r_scaled_i64.value.scale, 0);

    cfg.representation = PriceRepresentation::FixedPoint;
    cfg.scale = 2;
    auto r_fp_int = PriceNormalizer::normalize("10025", cfg);
    ASSERT_TRUE(r_fp_int.ok);
    EXPECT_EQ(r_fp_int.value.mantissa, 10025);
    EXPECT_EQ(r_fp_int.value.scale, 2);

    auto r_fp_dec = PriceNormalizer::normalize("100.25", cfg);
    ASSERT_TRUE(r_fp_dec.ok);
    EXPECT_EQ(r_fp_dec.value.mantissa, 10025);
    EXPECT_EQ(r_fp_dec.value.scale, 2);

    auto r_fp_i64 = PriceNormalizer::normalize_fixed_point(99950, 2, cfg);
    ASSERT_TRUE(r_fp_i64.ok);
    EXPECT_EQ(r_fp_i64.value.mantissa, 99950);
    EXPECT_EQ(r_fp_i64.value.scale, 2);
}

TEST(PriceNormalizerTest, DoubleUpstreamFiniteNonFiniteAndPrecision) {
    PriceFieldConfig cfg;
    cfg.representation = PriceRepresentation::DoubleUpstream;

    auto r_ok = PriceNormalizer::normalize_double(100.25, cfg);
    ASSERT_TRUE(r_ok.ok);
    EXPECT_EQ(r_ok.value.mantissa, 10025);
    EXPECT_EQ(r_ok.value.scale, 2);

    auto r_small = PriceNormalizer::normalize_double(0.0001, cfg);
    ASSERT_TRUE(r_small.ok);
    EXPECT_EQ(r_small.value.mantissa, 1);
    EXPECT_EQ(r_small.value.scale, 4);

    auto r_sci = PriceNormalizer::normalize("1.25e2", cfg);
    ASSERT_TRUE(r_sci.ok);
    EXPECT_EQ(r_sci.value.mantissa, 125);
    EXPECT_EQ(r_sci.value.scale, 0);

    auto r_nan = PriceNormalizer::normalize_double(std::numeric_limits<double>::quiet_NaN(), cfg);
    EXPECT_FALSE(r_nan.ok);
    EXPECT_EQ(r_nan.error->code, NormalizationErrorCode::NON_FINITE_PRICE);

    auto r_inf = PriceNormalizer::normalize_double(std::numeric_limits<double>::infinity(), cfg);
    EXPECT_FALSE(r_inf.ok);
    EXPECT_EQ(r_inf.error->code, NormalizationErrorCode::NON_FINITE_PRICE);

    auto r_neg_inf = PriceNormalizer::normalize_double(-std::numeric_limits<double>::infinity(), cfg);
    EXPECT_FALSE(r_neg_inf.ok);
    EXPECT_EQ(r_neg_inf.error->code, NormalizationErrorCode::NON_FINITE_PRICE);

    auto r_noisy = PriceNormalizer::normalize_double(0.1 + 0.2, cfg);
    EXPECT_FALSE(r_noisy.ok);
    EXPECT_EQ(r_noisy.error->code, NormalizationErrorCode::PRICE_PRECISION_EXCEEDED);

    auto r_neg = PriceNormalizer::normalize_double(-5.25, cfg);
    EXPECT_FALSE(r_neg.ok);
    EXPECT_EQ(r_neg.error->code, NormalizationErrorCode::NEGATIVE_PRICE_PROHIBITED);
}

// ============================================================================
// PriceTickConverter Tests
// ============================================================================

TEST(PriceTickConverterTest, ExactTickAlignmentAndRoundTrip) {
    const auto aapl = make_equity_instrument();
    const auto es = make_futures_instrument();
    const auto btc = make_crypto_instrument();

    PriceFieldConfig cfg;
    cfg.representation = PriceRepresentation::DecimalString;

    auto r1 = PriceTickConverter::normalize_and_convert("182.34", aapl, cfg);
    ASSERT_TRUE(r1.ok);
    EXPECT_EQ(r1.price_ticks, 18234);
    EXPECT_EQ(PriceTickConverter::ticks_to_decimal_string(r1.price_ticks, aapl.tick_size), "182.34");

    auto r2 = PriceTickConverter::normalize_and_convert("5425.75", es, cfg);
    ASSERT_TRUE(r2.ok);
    EXPECT_EQ(r2.price_ticks, 21703);
    EXPECT_EQ(PriceTickConverter::ticks_to_decimal_string(r2.price_ticks, es.tick_size), "5425.75");

    // Small tick + large price
    auto r3 = PriceTickConverter::normalize_and_convert("50000000.00000005", btc, cfg);
    ASSERT_TRUE(r3.ok);
    EXPECT_EQ(r3.price_ticks, 5000000000000005LL);
    const std::string display = PriceTickConverter::ticks_to_decimal_string(r3.price_ticks, btc.tick_size);
    EXPECT_EQ(display, "50000000.00000005");
    auto r3_rt = PriceTickConverter::normalize_and_convert(display, btc, cfg);
    ASSERT_TRUE(r3_rt.ok);
    EXPECT_EQ(r3_rt.price_ticks, r3.price_ticks);
}

TEST(PriceTickConverterTest, RejectsOffGridPricesNeverSilentlyRounds) {
    const auto aapl = make_equity_instrument();
    const auto es = make_futures_instrument();
    PriceFieldConfig cfg;

    auto r_aapl = PriceTickConverter::normalize_and_convert("182.345", aapl, cfg);
    EXPECT_FALSE(r_aapl.ok);
    ASSERT_TRUE(r_aapl.error.has_value());
    EXPECT_EQ(r_aapl.error->code, NormalizationErrorCode::PRICE_OFF_TICK_GRID);

    auto r_es = PriceTickConverter::normalize_and_convert("5425.10", es, cfg);
    EXPECT_FALSE(r_es.ok);
    EXPECT_EQ(r_es.error->code, NormalizationErrorCode::PRICE_OFF_TICK_GRID);
}

TEST(PriceTickConverterTest, NegativeAndZeroPriceHandling) {
    const auto aapl = make_equity_instrument();
    const auto spread = make_spread_instrument();

    PriceFieldConfig cfg;
    cfg.allow_negative_prices = true;

    // Prohibited on AAPL
    auto r_neg_aapl = PriceTickConverter::normalize_and_convert("-1.00", aapl, cfg);
    EXPECT_FALSE(r_neg_aapl.ok);
    EXPECT_EQ(r_neg_aapl.error->code, NormalizationErrorCode::NEGATIVE_PRICE_PROHIBITED);

    auto r_zero_aapl = PriceTickConverter::normalize_and_convert("0.00", aapl, cfg);
    EXPECT_FALSE(r_zero_aapl.ok);
    EXPECT_EQ(r_zero_aapl.error->code, NormalizationErrorCode::INVALID_PRICE);

    // Allowed on spread
    auto r_neg_spread = PriceTickConverter::normalize_and_convert("-1.25", spread, cfg);
    ASSERT_TRUE(r_neg_spread.ok);
    EXPECT_EQ(r_neg_spread.price_ticks, -5);
    EXPECT_EQ(PriceTickConverter::ticks_to_decimal_string(r_neg_spread.price_ticks, spread.tick_size), "-1.25");

    auto r_zero_spread = PriceTickConverter::normalize_and_convert("0.00", spread, cfg);
    ASSERT_TRUE(r_zero_spread.ok);
    EXPECT_EQ(r_zero_spread.price_ticks, 0);
    EXPECT_EQ(PriceTickConverter::ticks_to_decimal_string(0, spread.tick_size), "0.00");
}

TEST(PriceTickConverterTest, MetadataInvalidTickAndOverflow) {
    InstrumentReference missing;
    auto r_missing = PriceTickConverter::convert(validation::DecimalValue{100, 0, false}, missing);
    EXPECT_FALSE(r_missing.ok);
    EXPECT_EQ(r_missing.error->code, NormalizationErrorCode::MISSING_INSTRUMENT_METADATA);

    auto bad_tick = make_equity_instrument();
    bad_tick.tick_size = validation::DecimalValue{0, 2, false};
    bad_tick.tick_size_str = "0.00";
    auto r_bad_tick = PriceTickConverter::convert(validation::DecimalValue{10000, 2, false}, bad_tick);
    EXPECT_FALSE(r_bad_tick.ok);
    EXPECT_EQ(r_bad_tick.error->code, NormalizationErrorCode::INVALID_TICK_SIZE);
    EXPECT_FALSE(PriceTickConverter::ticks_to_decimal_string(10, bad_tick).has_value());

    // Overflow: 8e14 / 1e-8 = 8e22 > INT64_MAX (~9.22e18)
    const auto btc = make_crypto_instrument();
    auto r_ovf = PriceTickConverter::convert(validation::DecimalValue{800000000000000LL, 0, false}, btc);
    EXPECT_FALSE(r_ovf.ok);
    ASSERT_TRUE(r_ovf.error.has_value());
    EXPECT_EQ(r_ovf.error->code, NormalizationErrorCode::TICK_CONVERSION_OVERFLOW);
}

// ============================================================================
// QuantityUnitConverter Tests
// ============================================================================

TEST(QuantityUnitConverterTest, IntegerDecimalScaledLotContractRepresentations) {
    auto aapl = make_equity_instrument();
    aapl.lot_size = validation::DecimalValue{100, 0, false};
    aapl.lot_size_str = "100";
    aapl.minimum_quantity_increment = 100;

    QuantityFieldConfig cfg;
    cfg.representation = QuantityRepresentation::Integer;
    auto r_int = QuantityUnitConverter::convert("300", CanonicalEventType::AddOrder, aapl, cfg);
    ASSERT_TRUE(r_int.ok);
    EXPECT_EQ(r_int.quantity_units, 300);

    cfg.representation = QuantityRepresentation::LotBased;
    auto r_lot = QuantityUnitConverter::convert("3", CanonicalEventType::AddOrder, aapl, cfg);
    ASSERT_TRUE(r_lot.ok);
    EXPECT_EQ(r_lot.quantity_units, 300);

    const auto btc = make_crypto_instrument();
    cfg.representation = QuantityRepresentation::DecimalString;
    auto r_dec = QuantityUnitConverter::convert("0.0125", CanonicalEventType::Trade, btc, cfg);
    ASSERT_TRUE(r_dec.ok);
    EXPECT_EQ(r_dec.quantity_units, 1250000);
    EXPECT_EQ(QuantityUnitConverter::units_to_decimal_string(r_dec.quantity_units, btc.quantity_scale), "0.01250000");

    cfg.representation = QuantityRepresentation::ScaledInteger;
    cfg.scale = 4;
    auto r_scaled = QuantityUnitConverter::convert("125", CanonicalEventType::ModifyOrder, btc, cfg);
    ASSERT_TRUE(r_scaled.ok);
    EXPECT_EQ(r_scaled.quantity_units, 1250000);
}

TEST(QuantityUnitConverterTest, LotAndIncrementValidationAndDepthSnapshotExemption) {
    auto aapl = make_equity_instrument();
    aapl.lot_size = validation::DecimalValue{100, 0, false};
    aapl.lot_size_str = "100";
    aapl.minimum_quantity_increment = 100;

    QuantityFieldConfig cfg;
    cfg.representation = QuantityRepresentation::Integer;

    // Off-lot rejected on AddOrder
    auto r_off = QuantityUnitConverter::convert("150", CanonicalEventType::AddOrder, aapl, cfg);
    EXPECT_FALSE(r_off.ok);
    EXPECT_EQ(r_off.error->code, NormalizationErrorCode::QUANTITY_OFF_LOT_GRID);

    // Below minimum (when lot_size=1, min_increment=100)
    aapl.lot_size = validation::DecimalValue{1, 0, false};
    aapl.lot_size_str = "1";
    auto r_min = QuantityUnitConverter::convert("50", CanonicalEventType::AddOrder, aapl, cfg);
    EXPECT_FALSE(r_min.ok);
    EXPECT_EQ(r_min.error->code, NormalizationErrorCode::QUANTITY_BELOW_MINIMUM);

    // DepthSnapshot aggregate exemption allows odd-lot / below-min aggregate quantity
    aapl.lot_size = validation::DecimalValue{100, 0, false};
    aapl.lot_size_str = "100";
    auto r_snap = QuantityUnitConverter::convert("150", CanonicalEventType::DepthSnapshot, aapl, cfg);
    ASSERT_TRUE(r_snap.ok);
    EXPECT_EQ(r_snap.quantity_units, 150);
    EXPECT_TRUE(r_snap.aggregate_exemption_applied);
}

TEST(QuantityUnitConverterTest, FractionalZeroNegativeAndPrecisionLoss) {
    const auto aapl = make_equity_instrument();
    auto btc = make_crypto_instrument();
    btc.quantity_scale = 4;
    btc.minimum_quantity_increment = 1;

    QuantityFieldConfig cfg;
    cfg.representation = QuantityRepresentation::DecimalString;

    // Fractional prohibited on equity
    auto r_frac = QuantityUnitConverter::convert("10.5", CanonicalEventType::AddOrder, aapl, cfg);
    EXPECT_FALSE(r_frac.ok);
    EXPECT_EQ(r_frac.error->code, NormalizationErrorCode::FRACTIONAL_QUANTITY_PROHIBITED);

    // Precision loss on crypto when input has more non-zero decimals than quantity_scale
    auto r_loss = QuantityUnitConverter::convert("0.00015", CanonicalEventType::DepthSnapshot, btc, cfg);
    EXPECT_FALSE(r_loss.ok);
    EXPECT_EQ(r_loss.error->code, NormalizationErrorCode::QUANTITY_PRECISION_LOSS);

    // Trailing zeros beyond quantity_scale are exact (no precision loss)
    auto r_exact = QuantityUnitConverter::convert("0.000100", CanonicalEventType::AddOrder, btc, cfg);
    ASSERT_TRUE(r_exact.ok);
    EXPECT_EQ(r_exact.quantity_units, 1);

    // Negative always rejected
    auto r_neg = QuantityUnitConverter::convert("-10", CanonicalEventType::CancelOrder, aapl, cfg);
    EXPECT_FALSE(r_neg.ok);
    EXPECT_EQ(r_neg.error->code, NormalizationErrorCode::NEGATIVE_QUANTITY);

    // Zero rejected on AddOrder / Trade / DepthSnapshot, allowed on CancelOrder when enabled
    auto r_zero_add = QuantityUnitConverter::convert("0", CanonicalEventType::AddOrder, aapl, cfg);
    EXPECT_FALSE(r_zero_add.ok);
    EXPECT_EQ(r_zero_add.error->code, NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED);

    auto r_zero_snap = QuantityUnitConverter::convert("0", CanonicalEventType::DepthSnapshot, aapl, cfg);
    EXPECT_FALSE(r_zero_snap.ok);
    EXPECT_EQ(r_zero_snap.error->code, NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED);

    cfg.allow_zero_quantity_on_cancel = true;
    auto r_zero_cancel_ok = QuantityUnitConverter::convert("0", CanonicalEventType::CancelOrder, aapl, cfg);
    ASSERT_TRUE(r_zero_cancel_ok.ok);
    EXPECT_EQ(r_zero_cancel_ok.quantity_units, 0);

    cfg.allow_zero_quantity_on_cancel = false;
    auto r_zero_cancel_no = QuantityUnitConverter::convert("0", CanonicalEventType::CancelOrder, aapl, cfg);
    EXPECT_FALSE(r_zero_cancel_no.ok);
    EXPECT_EQ(r_zero_cancel_no.error->code, NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED);
}

TEST(QuantityUnitConverterTest, ContractMultiplierSeparateByDefaultAndAppliedWhenEnabled) {
    const auto es = make_futures_instrument(); // contract_multiplier = 50
    QuantityFieldConfig cfg;
    cfg.representation = QuantityRepresentation::Contract;
    cfg.apply_contract_multiplier = false;

    auto r_default = QuantityUnitConverter::convert("4", CanonicalEventType::Trade, es, cfg);
    ASSERT_TRUE(r_default.ok);
    EXPECT_EQ(r_default.quantity_units, 4);
    EXPECT_FALSE(r_default.contract_multiplier_applied);

    cfg.apply_contract_multiplier = true;
    auto r_mult = QuantityUnitConverter::convert("4", CanonicalEventType::Trade, es, cfg);
    ASSERT_TRUE(r_mult.ok);
    EXPECT_EQ(r_mult.quantity_units, 200);
    EXPECT_TRUE(r_mult.contract_multiplier_applied);
}

TEST(QuantityUnitConverterTest, OverflowDetection) {
    const auto btc = make_crypto_instrument(); // quantity_scale = 8
    QuantityFieldConfig cfg;
    cfg.representation = QuantityRepresentation::Integer;

    // 1e12 * 10^8 = 1e20 > INT64_MAX
    auto r_ovf = QuantityUnitConverter::convert("1000000000000", CanonicalEventType::DepthSnapshot, btc, cfg);
    EXPECT_FALSE(r_ovf.ok);
    ASSERT_TRUE(r_ovf.error.has_value());
    EXPECT_EQ(r_ovf.error->code, NormalizationErrorCode::QUANTITY_OVERFLOW);

    auto es = make_futures_instrument();
    es.contract_multiplier = validation::DecimalValue{1000000000LL, 0, false};
    cfg.representation = QuantityRepresentation::Contract;
    cfg.apply_contract_multiplier = true;
    auto r_mult_ovf = QuantityUnitConverter::convert("100000000000", CanonicalEventType::Trade, es, cfg);
    EXPECT_FALSE(r_mult_ovf.ok);
    EXPECT_EQ(r_mult_ovf.error->code, NormalizationErrorCode::QUANTITY_OVERFLOW);
}

} // namespace
} // namespace lob::ingestion::event_normalization
