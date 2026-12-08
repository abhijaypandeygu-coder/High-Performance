#include "ingestion/sequence_integrity/sequence_parser.hpp"

#include <cctype>
#include <charconv>
#include <limits>

#include <nlohmann/json.hpp>

namespace lob::ingestion::sequence_integrity {

namespace {

std::string trim_copy(const std::string& input) {
    std::size_t start = 0;
    while (start < input.size() && std::isspace(static_cast<unsigned char>(input[start]))) {
        ++start;
    }
    std::size_t end = input.size();
    while (end > start && std::isspace(static_cast<unsigned char>(input[end - 1]))) {
        --end;
    }
    return input.substr(start, end - start);
}

bool is_all_digits(const std::string& s) {
    if (s.empty()) {
        return false;
    }
    for (unsigned char c : s) {
        if (!std::isdigit(c)) {
            return false;
        }
    }
    return true;
}

bool looks_fractional(const std::string& s) {
    std::size_t dot_count = 0;
    std::size_t digit_count = 0;
    std::size_t idx = 0;
    if (!s.empty() && (s[0] == '+' || s[0] == '-')) {
        idx = 1;
    }
    for (; idx < s.size(); ++idx) {
        unsigned char c = static_cast<unsigned char>(s[idx]);
        if (c == '.') {
            ++dot_count;
        } else if (std::isdigit(c)) {
            ++digit_count;
        } else {
            return false;
        }
    }
    return dot_count == 1 && digit_count > 0;
}

} // namespace

ParsedSequence SequenceParser::parse_uint32(
    std::uint32_t value,
    const std::string& source_field) const {
    ParsedSequence out;
    out.value = static_cast<std::uint64_t>(value);
    out.numeric_type = SequenceNumericType::Uint32;
    out.status = SequenceParseStatus::Parsed;
    out.raw_value = std::to_string(value);
    out.source_field = source_field;
    return out;
}

ParsedSequence SequenceParser::parse_value(
    std::uint64_t value,
    SequenceNumericType numeric_type,
    const std::string& source_field) const {
    ParsedSequence out;
    out.numeric_type = numeric_type;
    out.raw_value = std::to_string(value);
    out.source_field = source_field;

    if (numeric_type == SequenceNumericType::Uint32 &&
        value > static_cast<std::uint64_t>(std::numeric_limits<std::uint32_t>::max())) {
        out.status = SequenceParseStatus::Overflow;
        out.error_message = "Sequence value exceeds uint32 maximum: " + out.raw_value;
        return out;
    }

    out.value = value;
    out.status = SequenceParseStatus::Parsed;
    return out;
}

ParsedSequence SequenceParser::parse_string(
    const std::string& raw,
    SequenceNumericType numeric_type,
    const std::string& source_field) const {
    ParsedSequence out;
    out.numeric_type = numeric_type;
    out.raw_value = raw;
    out.source_field = source_field;

    const std::string trimmed = trim_copy(raw);
    if (trimmed.empty()) {
        out.status = SequenceParseStatus::Empty;
        out.error_message = "Sequence string is empty";
        return out;
    }

    if (trimmed[0] == '-') {
        // Distinguish negative numbers from arbitrary malformed strings starting with '-'
        const std::string rest = trimmed.substr(1);
        if (is_all_digits(rest) || looks_fractional(trimmed)) {
            out.status = SequenceParseStatus::Negative;
            out.error_message = "Negative sequence number is not allowed: " + raw;
            return out;
        }
        out.status = SequenceParseStatus::Malformed;
        out.error_message = "Malformed sequence string: " + raw;
        return out;
    }

    if (looks_fractional(trimmed)) {
        out.status = SequenceParseStatus::Fractional;
        out.error_message = "Fractional sequence number is not allowed: " + raw;
        return out;
    }

    std::string digits = trimmed;
    if (digits[0] == '+') {
        digits = digits.substr(1);
    }

    if (!is_all_digits(digits)) {
        out.status = SequenceParseStatus::Malformed;
        out.error_message = "Malformed sequence string: " + raw;
        return out;
    }

    std::uint64_t parsed = 0;
    const char* begin = digits.data();
    const char* end = digits.data() + digits.size();
    auto [ptr, ec] = std::from_chars(begin, end, parsed);
    if (ec == std::errc::result_out_of_range) {
        out.status = SequenceParseStatus::Overflow;
        out.error_message = "Sequence value overflows uint64: " + raw;
        return out;
    }
    if (ec != std::errc{} || ptr != end) {
        out.status = SequenceParseStatus::Malformed;
        out.error_message = "Failed to parse sequence string: " + raw;
        return out;
    }

    if (numeric_type == SequenceNumericType::Uint32 &&
        parsed > static_cast<std::uint64_t>(std::numeric_limits<std::uint32_t>::max())) {
        out.status = SequenceParseStatus::Overflow;
        out.error_message = "Sequence value exceeds uint32 maximum: " + raw;
        return out;
    }

    out.value = parsed;
    out.status = SequenceParseStatus::Parsed;
    return out;
}

ParsedSequence SequenceParser::parse_record(
    const sources::RawMarketRecord& record,
    const SequencePolicy& policy) const {
    const std::string& field = policy.sequence_field;

    // Primary path: read directly from RawMarketRecord::source_sequence
    if (field == "source_sequence" && record.source_sequence.has_value()) {
        return parse_value(*record.source_sequence, policy.numeric_type, "source_sequence");
    }

    // Metadata path: either configured metadata field or fallback when source_sequence is absent
    const bool check_metadata =
        (field != "source_sequence") ||
        (policy.allow_metadata_fallback && !record.source_metadata.empty());

    if (check_metadata && !record.source_metadata.empty()) {
        try {
            const auto meta = nlohmann::json::parse(record.source_metadata);
            if (meta.is_object() && meta.contains(field)) {
                const auto& val = meta.at(field);
                if (val.is_null()) {
                    ParsedSequence missing;
                    missing.numeric_type = policy.numeric_type;
                    missing.status = SequenceParseStatus::Missing;
                    missing.source_field = field;
                    missing.error_message = "Sequence metadata field is null";
                    return missing;
                }
                if (val.is_number_unsigned()) {
                    return parse_value(val.get<std::uint64_t>(), policy.numeric_type, field);
                }
                if (val.is_number_integer()) {
                    const auto signed_val = val.get<std::int64_t>();
                    if (signed_val < 0) {
                        ParsedSequence neg;
                        neg.numeric_type = policy.numeric_type;
                        neg.status = SequenceParseStatus::Negative;
                        neg.raw_value = std::to_string(signed_val);
                        neg.source_field = field;
                        neg.error_message = "Negative sequence number in metadata: " + neg.raw_value;
                        return neg;
                    }
                    return parse_value(static_cast<std::uint64_t>(signed_val), policy.numeric_type, field);
                }
                if (val.is_number_float()) {
                    ParsedSequence frac;
                    frac.numeric_type = policy.numeric_type;
                    frac.status = SequenceParseStatus::Fractional;
                    frac.raw_value = val.dump();
                    frac.source_field = field;
                    frac.error_message = "Fractional sequence number in metadata: " + frac.raw_value;
                    return frac;
                }
                if (val.is_string()) {
                    return parse_string(val.get<std::string>(), policy.numeric_type, field);
                }
                ParsedSequence malformed;
                malformed.numeric_type = policy.numeric_type;
                malformed.status = SequenceParseStatus::Malformed;
                malformed.raw_value = val.dump();
                malformed.source_field = field;
                malformed.error_message = "Unsupported JSON type for sequence field '" + field + "'";
                return malformed;
            }
        } catch (const std::exception&) {
            // If metadata is not valid JSON, fall through to Missing (unless field != source_sequence)
        }
    }

    // Fallback to source_sequence if custom field wasn't found in metadata
    if (field != "source_sequence" && record.source_sequence.has_value()) {
        return parse_value(*record.source_sequence, policy.numeric_type, "source_sequence");
    }

    ParsedSequence missing;
    missing.numeric_type = policy.numeric_type;
    missing.status = SequenceParseStatus::Missing;
    missing.source_field = field;
    missing.error_message = "Sequence number is missing";
    return missing;
}

ParsedSequence SequenceParser::make_synthetic(
    std::uint64_t value,
    SequenceNumericType numeric_type) const {
    ParsedSequence out = parse_value(value, numeric_type, "synthetic");
    if (out.status == SequenceParseStatus::Parsed) {
        out.status = SequenceParseStatus::SyntheticGenerated;
    }
    return out;
}

} // namespace lob::ingestion::sequence_integrity
