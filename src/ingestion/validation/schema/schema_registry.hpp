#pragma once

#include <optional>
#include <string>
#include <unordered_map>

#include <nlohmann/json.hpp>

#include "ingestion/sources/common/source_error.hpp"
#include "ingestion/validation/schema/schema_definition.hpp"

namespace lob::ingestion::validation {

class SchemaRegistry {
public:
    SchemaRegistry();

    void register_default_schemas();

    sources::Result<void> load_event_schemas_from_file(const std::string& file_path);
    sources::Result<void> load_event_schemas_from_json(const nlohmann::json& j,
                                                       const std::string& context = "event_schemas.json");

    sources::Result<void> load_instrument_rules_from_file(const std::string& file_path);
    sources::Result<void> load_instrument_rules_from_json(const nlohmann::json& j,
                                                          const std::string& context = "instrument_rules.json");

    void register_event_schema(EventSchema schema);
    void register_instrument_rule(InstrumentRule rule);

    sources::Result<void> register_event_alias(const std::string& source_id,
                                               const std::string& alias,
                                               const std::string& canonical_action_name);

    sources::Result<void> register_side_alias(const std::string& source_id,
                                              const std::string& alias,
                                              CanonicalSide side);

    [[nodiscard]] std::optional<EventSchema> find_event_schema(const std::string& canonical_action_name) const;
    [[nodiscard]] std::optional<InstrumentRule> find_instrument_rule(const std::string& instrument_id) const;

    enum class AliasLookupStatus {
        Found,
        NotFound,
        Ambiguous
    };

    struct EventAliasResult {
        AliasLookupStatus status{AliasLookupStatus::NotFound};
        std::string canonical_action_name;
        CanonicalEventAction canonical_action{CanonicalEventAction::Unknown};
    };

    struct SideAliasResult {
        AliasLookupStatus status{AliasLookupStatus::NotFound};
        CanonicalSide canonical_side{CanonicalSide::Unknown};
    };

    [[nodiscard]] EventAliasResult resolve_event_action(const std::string& source_id,
                                                          const std::string& raw_action,
                                                          bool case_sensitive) const;

    [[nodiscard]] SideAliasResult resolve_side(const std::string& source_id,
                                               const std::string& raw_side,
                                               bool case_sensitive) const;

    [[nodiscard]] const std::string& schema_version() const noexcept { return schema_version_; }
    [[nodiscard]] const std::string& instrument_rule_version() const noexcept { return instrument_rule_version_; }

private:
    static std::string normalize_key(const std::string& s, bool case_sensitive);

    std::string schema_version_{"1.0"};
    std::string instrument_rule_version_{"1.0"};

    std::unordered_map<std::string, EventSchema> event_schemas_;
    std::unordered_map<std::string, InstrumentRule> instrument_rules_;

    // key: "<source_id>::<alias>" or "global::<alias>"
    std::unordered_map<std::string, std::string> event_aliases_;
    std::unordered_map<std::string, bool> ambiguous_event_aliases_;

    std::unordered_map<std::string, CanonicalSide> side_aliases_;
    std::unordered_map<std::string, bool> ambiguous_side_aliases_;
};

} // namespace lob::ingestion::validation
