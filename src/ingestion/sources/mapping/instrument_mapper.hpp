#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <nlohmann/json.hpp>

#include "ingestion/sources/common/source_error.hpp"

namespace lob::ingestion::sources {

enum class MappingStatus {
    Active,
    Suspended,
    Inactive
};

enum class ResolutionStatus {
    Resolved,
    Unknown,
    Ambiguous,
    Inactive
};

struct InstrumentMappingEntry {
    std::string internal_instrument_id;
    std::string internal_symbol;
    std::string source_identifier;
    std::string provider_identifier;
    std::string exchange;
    std::string asset_class;
    std::string currency;
    std::optional<double> tick_size;
    std::optional<std::int64_t> lot_size;
    MappingStatus status{MappingStatus::Active};
};

struct MappingAuditRecord {
    std::string source_identifier;
    std::string resolved_internal_identifier;
    std::string config_version;
    std::int64_t mapping_timestamp_ns{0};
    ResolutionStatus resolution_status{ResolutionStatus::Unknown};
};

struct MappingResolution {
    InstrumentMappingEntry entry;
    MappingAuditRecord audit;
};

class InstrumentMapper {
public:
    InstrumentMapper() = default;

    Result<void> load_from_file(const std::string& file_path);
    Result<void> load_from_json(const nlohmann::json& j, const std::string& context = "instruments.json");
    Result<void> reload_from_file(const std::string& file_path);

    [[nodiscard]] Result<MappingResolution> resolve(
        const std::string& source_id,
        const std::string& provider_id,
        const std::string& source_symbol) const;

    [[nodiscard]] const std::string& config_version() const noexcept { return config_version_; }
    [[nodiscard]] std::size_t mapping_count() const noexcept { return entries_.size(); }

    [[nodiscard]] std::uint64_t resolved_count() const noexcept { return resolved_count_; }
    [[nodiscard]] std::uint64_t unknown_count() const noexcept { return unknown_count_; }
    [[nodiscard]] std::uint64_t ambiguous_count() const noexcept { return ambiguous_count_; }

private:
    static std::string make_key(const std::string& scope, const std::string& source_symbol);

    std::string config_version_{"1.0"};
    std::vector<InstrumentMappingEntry> entries_;
    std::unordered_map<std::string, std::size_t> by_source_key_;
    std::unordered_map<std::string, std::size_t> by_provider_key_;
    std::unordered_map<std::string, std::vector<std::size_t>> by_symbol_fallback_;

    mutable std::uint64_t resolved_count_{0};
    mutable std::uint64_t unknown_count_{0};
    mutable std::uint64_t ambiguous_count_{0};
};

} // namespace lob::ingestion::sources
