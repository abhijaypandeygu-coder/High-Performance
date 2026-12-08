#include "ingestion/event_normalization/side_normalizer.hpp"

namespace lob::ingestion::event_normalization {

namespace {

NormalizationError make_side_error(
    NormalizationErrorCode code,
    const std::string& field,
    const std::string& raw_value,
    const std::string& message) {
    NormalizationError err;
    err.code = code;
    err.field = field;
    err.raw_value = raw_value;
    err.message = message;
    err.component = "SideNormalizer";
    return err;
}

} // namespace

NormalizedSideResult SideNormalizer::normalize_order_side(
    std::string_view raw_side,
    const MappingProfile& profile) {
    NormalizedSideResult res;
    res.context = SideContext::OrderSide;
    res.original_value = std::string(raw_side);

    const std::string key = profile.make_lookup_key(raw_side);
    if (key.empty()) {
        res.error = make_side_error(
            NormalizationErrorCode::MISSING_SIDE,
            profile.fields.side_field,
            res.original_value,
            "Order side value is empty");
        return res;
    }

    auto it = profile.side_mapping.find(key);
    if (it == profile.side_mapping.end() || it->second == CanonicalSide::Unknown) {
        res.error = make_side_error(
            NormalizationErrorCode::INVALID_SIDE,
            profile.fields.side_field,
            res.original_value,
            "Unrecognized order side '" + res.original_value + "' for profile '" + profile.profile_id + "'");
        return res;
    }

    res.ok = true;
    res.canonical_side = it->second;
    return res;
}

NormalizedSideResult SideNormalizer::normalize_book_side(
    std::string_view raw_side,
    const MappingProfile& profile) {
    NormalizedSideResult res;
    res.context = SideContext::BookSide;
    res.original_value = std::string(raw_side);

    const std::string key = profile.make_lookup_key(raw_side);
    if (key.empty()) {
        res.error = make_side_error(
            NormalizationErrorCode::MISSING_SIDE,
            profile.fields.side_field,
            res.original_value,
            "Book side value is empty");
        return res;
    }

    const auto& table = !profile.book_side_mapping.empty()
                            ? profile.book_side_mapping
                            : profile.side_mapping;

    auto it = table.find(key);
    if (it == table.end() || it->second == CanonicalSide::Unknown) {
        res.error = make_side_error(
            NormalizationErrorCode::INVALID_SIDE,
            profile.fields.side_field,
            res.original_value,
            "Unrecognized book side '" + res.original_value + "' for profile '" + profile.profile_id + "'");
        return res;
    }

    res.ok = true;
    res.canonical_side = it->second;
    return res;
}

NormalizedSideResult SideNormalizer::normalize_aggressor_side(
    std::string_view raw_aggressor,
    const MappingProfile& profile,
    bool allow_unknown) {
    NormalizedSideResult res;
    res.context = SideContext::AggressorSide;
    res.original_value = std::string(raw_aggressor);
    res.aggressor_side = AggressorSide::Unknown;

    // Never infer aggressor side from price movement or default to buyer/seller.
    const std::string key = profile.make_lookup_key(raw_aggressor);
    if (key.empty()) {
        if (allow_unknown) {
            res.ok = true;
            res.aggressor_side = AggressorSide::Unknown;
            NormalizationWarning warn;
            warn.code = "AGGRESSOR_SIDE_UNKNOWN";
            warn.field = profile.fields.aggressor_side_field;
            warn.raw_value = res.original_value;
            warn.message = "Aggressor side not provided; preserved as Unknown without inference";
            warn.component = "SideNormalizer";
            res.warnings.push_back(std::move(warn));
            return res;
        }
        res.error = make_side_error(
            NormalizationErrorCode::INVALID_AGGRESSOR_SIDE,
            profile.fields.aggressor_side_field,
            res.original_value,
            "Aggressor side is missing and unknown aggressor side is disallowed");
        return res;
    }

    auto it = profile.aggressor_side_mapping.find(key);
    if (it == profile.aggressor_side_mapping.end()) {
        res.error = make_side_error(
            NormalizationErrorCode::INVALID_AGGRESSOR_SIDE,
            profile.fields.aggressor_side_field,
            res.original_value,
            "Unrecognized aggressor side '" + res.original_value + "' for profile '" + profile.profile_id + "'");
        return res;
    }

    res.aggressor_side = it->second;
    if (res.aggressor_side == AggressorSide::Unknown && !allow_unknown) {
        res.error = make_side_error(
            NormalizationErrorCode::INVALID_AGGRESSOR_SIDE,
            profile.fields.aggressor_side_field,
            res.original_value,
            "Aggressor side mapped to Unknown while unknown aggressor side is disallowed");
        return res;
    }

    res.ok = true;
    return res;
}

NormalizedSideResult SideNormalizer::normalize(
    std::string_view raw_value,
    SideContext context,
    const MappingProfile& profile,
    bool allow_unknown_aggressor) {
    switch (context) {
        case SideContext::OrderSide:
            return normalize_order_side(raw_value, profile);
        case SideContext::BookSide:
            return normalize_book_side(raw_value, profile);
        case SideContext::AggressorSide:
            return normalize_aggressor_side(raw_value, profile, allow_unknown_aggressor);
    }
    NormalizedSideResult res;
    res.context = context;
    res.original_value = std::string(raw_value);
    res.error = make_side_error(
        NormalizationErrorCode::INVALID_SIDE,
        profile.fields.side_field,
        res.original_value,
        "Unsupported SideContext");
    return res;
}

} // namespace lob::ingestion::event_normalization
