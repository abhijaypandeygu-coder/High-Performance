#include <gtest/gtest.h>

#include "ingestion/validation/config/validation_config.hpp"
#include "ingestion/validation/engine/decimal_value.hpp"
#include "ingestion/validation/schema/schema_registry.hpp"

namespace {

using namespace lob::ingestion::validation;

TEST(ValidationContractsTest, DecimalValueParsesAndExactDividesWithoutFloatDrift) {
    auto [px, err1] = DecimalValue::parse("100.05");
    ASSERT_EQ(err1, DecimalParseError::None);
    ASSERT_TRUE(px.has_value());

    auto [tick, err2] = DecimalValue::parse("0.05");
    ASSERT_EQ(err2, DecimalParseError::None);
    ASSERT_TRUE(tick.has_value());

    std::int64_t ticks = 0;
    EXPECT_TRUE(DecimalValue::exact_divide(*px, *tick, ticks));
    EXPECT_EQ(ticks, 2001);

    auto [bad_px, err3] = DecimalValue::parse("100.03");
    ASSERT_EQ(err3, DecimalParseError::None);
    EXPECT_FALSE(DecimalValue::exact_divide(*bad_px, *tick, ticks));

    auto [nan_px, err4] = DecimalValue::parse("NaN");
    EXPECT_EQ(err4, DecimalParseError::NonFiniteOrNan);
}

TEST(ValidationContractsTest, ValidationConfigRejectsInvalidPolicyValues) {
    const nlohmann::json bad = {
        {"schema_version", "1.0"},
        {"policies", {{"unknown_side", "ignore_silently"}}}
    };
    auto res = ValidationConfigLoader::load_from_json(bad);
    EXPECT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "VALIDATION_CONFIG_INVALID_POLICY_VALUE");
}

TEST(ValidationContractsTest, SchemaRegistryDetectsAmbiguousAliases) {
    SchemaRegistry reg;
    ASSERT_TRUE(reg.register_side_alias("src1", "1", CanonicalSide::Buy).ok());
    auto conflict = reg.register_side_alias("src1", "1", CanonicalSide::Sell);
    EXPECT_FALSE(conflict.ok());
    EXPECT_EQ(conflict.error().code, "SCHEMA_AMBIGUOUS_SIDE_ALIAS");

    auto lookup = reg.resolve_side("src1", "1", false);
    EXPECT_EQ(lookup.status, SchemaRegistry::AliasLookupStatus::Ambiguous);
}

} // namespace
