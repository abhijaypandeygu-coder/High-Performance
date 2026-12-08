#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <nlohmann/json.hpp>

#include "ingestion/event_normalization/mapping_profile.hpp"
#include "ingestion/sources/common/source_error.hpp"

namespace lob::ingestion::event_normalization {

class MappingProfileRegistry {
public:
    MappingProfileRegistry() = default;

    sources::Result<void> load_from_file(const std::string& file_path);
    sources::Result<void> load_from_json(
        const nlohmann::json& j,
        const std::string& context = "event_normalization.json");

    sources::Result<void> register_profile(MappingProfile profile);

    [[nodiscard]] std::optional<MappingProfile> resolve(
        const std::string& source_id,
        const std::string& provider_id = "",
        const std::string& feed_id = "") const;

    [[nodiscard]] const MappingProfile* find_by_id(const std::string& profile_id) const noexcept;
    [[nodiscard]] std::size_t size() const noexcept { return profiles_by_id_.size(); }
    [[nodiscard]] const std::string& config_version() const noexcept { return config_version_; }

    void clear();

private:
    static std::string make_scope_key(
        const std::string& source_id,
        const std::string& provider_id,
        const std::string& feed_id);

    static sources::SourceError make_config_error(
        const std::string& code,
        const std::string& context,
        const std::string& message);

    static sources::Result<MappingProfile> parse_profile(
        const nlohmann::json& item,
        const std::string& context);

    static sources::Result<MappingProfile> validate_and_normalize_profile(
        MappingProfile profile,
        const std::string& context);

    std::string config_version_{"1.0.0"};
    std::unordered_map<std::string, MappingProfile> profiles_by_id_;
    std::unordered_map<std::string, std::string> scope_to_profile_id_;
};

} // namespace lob::ingestion::event_normalization
