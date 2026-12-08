#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <nlohmann/json.hpp>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/instrument_reference.hpp"
#include "ingestion/sources/common/source_error.hpp"

namespace lob::ingestion::event_normalization {

struct InstrumentAlias {
    std::string alias_symbol;
    std::string instrument_id;
    std::string source_id;
    std::string provider_id;
    std::string exchange_id;
    std::optional<std::int64_t> valid_from_ns;
    std::optional<std::int64_t> valid_to_ns;

    [[nodiscard]] bool is_active_at(std::int64_t event_time_ns) const noexcept {
        if (valid_from_ns.has_value() && event_time_ns < *valid_from_ns) {
            return false;
        }
        if (valid_to_ns.has_value() && event_time_ns >= *valid_to_ns) {
            return false;
        }
        return true;
    }
};

struct InstrumentResolutionQuery {
    std::string raw_instrument_id;
    std::string internal_instrument_id;
    std::string source_id;
    std::string provider_id;
    std::string exchange_id;
    std::optional<std::int64_t> event_time_ns;
};

struct InstrumentResolutionResult {
    bool ok{false};
    std::optional<InstrumentReference> instrument;
    std::string matched_by;
    std::optional<NormalizationError> error;
    std::vector<std::string> candidate_ids;
};

class InstrumentIdResolver {
public:
    InstrumentIdResolver() = default;

    sources::Result<void> load_from_file(const std::string& file_path);
    sources::Result<void> load_from_json(
        const nlohmann::json& j,
        const std::string& context = "instrument_reference.json");

    sources::Result<void> register_instrument(InstrumentReference ref);
    sources::Result<void> register_alias(InstrumentAlias alias);

    [[nodiscard]] InstrumentResolutionResult resolve(
        const InstrumentResolutionQuery& query) const;

    [[nodiscard]] std::size_t instrument_count() const noexcept { return instruments_by_id_.size(); }
    [[nodiscard]] std::size_t alias_count() const noexcept { return total_aliases_; }
    [[nodiscard]] const std::string& catalog_version() const noexcept { return catalog_version_; }

    void clear();

private:
    static sources::SourceError make_config_error(
        const std::string& code,
        const std::string& context,
        const std::string& message);

    [[nodiscard]] InstrumentResolutionResult resolve_version_for_id(
        const std::string& instrument_id,
        const std::optional<std::int64_t>& event_time_ns,
        const std::string& matched_by,
        const std::string& raw_value) const;

    std::string catalog_version_{"1.0.0"};
    std::unordered_map<std::string, std::vector<InstrumentReference>> instruments_by_id_;
    std::unordered_map<std::string, std::vector<InstrumentAlias>> aliases_by_symbol_;
    std::size_t total_aliases_{0};
};

} // namespace lob::ingestion::event_normalization
