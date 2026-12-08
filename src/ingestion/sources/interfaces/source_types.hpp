#pragma once

#include <optional>
#include <string>
#include <string_view>

namespace lob::ingestion::sources {

enum class SourceType {
    Csv,
    Parquet,
    ExternalProvider,
    Synthetic
};

inline std::string to_string(SourceType type) {
    switch (type) {
        case SourceType::Csv: return "csv";
        case SourceType::Parquet: return "parquet";
        case SourceType::ExternalProvider: return "provider";
        case SourceType::Synthetic: return "synthetic";
    }
    return "unknown";
}

inline std::optional<SourceType> parse_source_type(std::string_view value) {
    if (value == "csv") return SourceType::Csv;
    if (value == "parquet") return SourceType::Parquet;
    if (value == "provider" || value == "external_provider") return SourceType::ExternalProvider;
    if (value == "synthetic") return SourceType::Synthetic;
    return std::nullopt;
}

} // namespace lob::ingestion::sources
