#include "ingestion/validation/schema/schema_registry.hpp"

#include <cctype>

namespace lob::ingestion::validation {

namespace {

CanonicalEventAction action_from_name(const std::string& name) {
    if (name == "ADD") return CanonicalEventAction::Add;
    if (name == "CANCEL") return CanonicalEventAction::Cancel;
    if (name == "MODIFY") return CanonicalEventAction::Modify;
    if (name == "TRADE") return CanonicalEventAction::Trade;
    if (name == "SNAPSHOT") return CanonicalEventAction::Snapshot;
    return CanonicalEventAction::Custom;
}

} // namespace

SchemaRegistry::SchemaRegistry() {
    register_default_schemas();
}

std::string SchemaRegistry::normalize_key(const std::string& s, bool case_sensitive) {
    if (case_sensitive) return s;
    std::string out = s;
    for (char& c : out) {
        c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    }
    return out;
}

void SchemaRegistry::register_default_schemas() {
    EventSchema add;
    add.canonical_action = CanonicalEventAction::Add;
    add.action_name = "ADD";
    add.side = FieldRequirement::Required;
    add.price = FieldRequirement::Required;
    add.quantity = FieldRequirement::Required;
    add.order_id = FieldRequirement::Optional;
    register_event_schema(add);

    EventSchema cancel;
    cancel.canonical_action = CanonicalEventAction::Cancel;
    cancel.action_name = "CANCEL";
    cancel.side = FieldRequirement::Conditional;
    cancel.price = FieldRequirement::Conditional;
    cancel.quantity = FieldRequirement::Required;
    cancel.order_id = FieldRequirement::Optional;
    cancel.require_positive_quantity = false; // Full cancel may report 0 remaining or positive qty
    register_event_schema(cancel);

    EventSchema modify;
    modify.canonical_action = CanonicalEventAction::Modify;
    modify.action_name = "MODIFY";
    modify.side = FieldRequirement::Conditional;
    modify.price = FieldRequirement::Required;
    modify.quantity = FieldRequirement::Required;
    modify.order_id = FieldRequirement::Optional;
    register_event_schema(modify);

    EventSchema trade;
    trade.canonical_action = CanonicalEventAction::Trade;
    trade.action_name = "TRADE";
    trade.side = FieldRequirement::Conditional;
    trade.price = FieldRequirement::Required;
    trade.quantity = FieldRequirement::Required;
    trade.enforce_lot_size = false; // Trades/executions may aggregate or cross multiple lots
    register_event_schema(trade);

    EventSchema snap;
    snap.canonical_action = CanonicalEventAction::Snapshot;
    snap.action_name = "SNAPSHOT";
    snap.side = FieldRequirement::Required;
    snap.price = FieldRequirement::Required;
    snap.quantity = FieldRequirement::Required;
    snap.enforce_lot_size = false; // Aggregate depth does not necessarily equal order lot size
    snap.is_aggregate_depth = true;
    register_event_schema(snap);

    // Default global canonical names
    (void)register_event_alias("", "ADD", "ADD");
    (void)register_event_alias("", "CANCEL", "CANCEL");
    (void)register_event_alias("", "MODIFY", "MODIFY");
    (void)register_event_alias("", "TRADE", "TRADE");
    (void)register_event_alias("", "SNAPSHOT", "SNAPSHOT");
    (void)register_event_alias("", "DEPTH_UPDATE", "SNAPSHOT");

    // Default global canonical sides
    (void)register_side_alias("", "BUY", CanonicalSide::Buy);
    (void)register_side_alias("", "B", CanonicalSide::Buy);
    (void)register_side_alias("", "BID", CanonicalSide::Buy);
    (void)register_side_alias("", "SELL", CanonicalSide::Sell);
    (void)register_side_alias("", "S", CanonicalSide::Sell);
    (void)register_side_alias("", "ASK", CanonicalSide::Sell);
}

void SchemaRegistry::register_event_schema(EventSchema schema) {
    event_schemas_[schema.action_name] = std::move(schema);
}

void SchemaRegistry::register_instrument_rule(InstrumentRule rule) {
    if (!rule.tick_size.has_value() && !rule.tick_size_str.empty()) {
        auto [dec, err] = DecimalValue::parse(rule.tick_size_str);
        if (err == DecimalParseError::None && dec.has_value()) {
            rule.tick_size = dec;
        }
    }
    if (!rule.lot_size.has_value() && !rule.lot_size_str.empty()) {
        auto [dec, err] = DecimalValue::parse(rule.lot_size_str);
        if (err == DecimalParseError::None && dec.has_value()) {
            rule.lot_size = dec;
        }
    }
    instrument_rules_[rule.instrument_id] = std::move(rule);
}

sources::Result<void> SchemaRegistry::register_event_alias(const std::string& source_id,
                                                           const std::string& alias,
                                                           const std::string& canonical_action_name) {
    const std::string scope = source_id.empty() ? "global" : source_id;
    const std::string key = scope + "::" + normalize_key(alias, false);
    auto it = event_aliases_.find(key);
    if (it != event_aliases_.end() && it->second != canonical_action_name) {
        ambiguous_event_aliases_[key] = true;
        return sources::Result<void>::failure(sources::SourceError{
            "SCHEMA_AMBIGUOUS_EVENT_ALIAS",
            sources::ErrorCategory::Configuration,
            sources::ErrorSeverity::ConfigurationIntervention,
            source_id,
            alias,
            std::nullopt,
            std::nullopt,
            "Ambiguous event action alias '" + alias + "' for scope '" + scope + "'"
        });
    }
    event_aliases_[key] = canonical_action_name;
    return sources::Result<void>::success();
}

sources::Result<void> SchemaRegistry::register_side_alias(const std::string& source_id,
                                                          const std::string& alias,
                                                          CanonicalSide side) {
    const std::string scope = source_id.empty() ? "global" : source_id;
    const std::string key = scope + "::" + normalize_key(alias, false);
    auto it = side_aliases_.find(key);
    if (it != side_aliases_.end() && it->second != side) {
        ambiguous_side_aliases_[key] = true;
        return sources::Result<void>::failure(sources::SourceError{
            "SCHEMA_AMBIGUOUS_SIDE_ALIAS",
            sources::ErrorCategory::Configuration,
            sources::ErrorSeverity::ConfigurationIntervention,
            source_id,
            alias,
            std::nullopt,
            std::nullopt,
            "Ambiguous side alias '" + alias + "' for scope '" + scope + "'"
        });
    }
    side_aliases_[key] = side;
    return sources::Result<void>::success();
}

std::optional<EventSchema> SchemaRegistry::find_event_schema(const std::string& canonical_action_name) const {
    auto it = event_schemas_.find(canonical_action_name);
    if (it == event_schemas_.end()) return std::nullopt;
    return it->second;
}

std::optional<InstrumentRule> SchemaRegistry::find_instrument_rule(const std::string& instrument_id) const {
    auto it = instrument_rules_.find(instrument_id);
    if (it == instrument_rules_.end()) return std::nullopt;
    return it->second;
}

SchemaRegistry::EventAliasResult SchemaRegistry::resolve_event_action(const std::string& source_id,
                                                                      const std::string& raw_action,
                                                                      bool case_sensitive) const {
    const std::string norm = normalize_key(raw_action, case_sensitive);
    if (!source_id.empty()) {
        const std::string scoped_key = source_id + "::" + normalize_key(raw_action, false);
        if (ambiguous_event_aliases_.contains(scoped_key)) {
            return EventAliasResult{AliasLookupStatus::Ambiguous, "", CanonicalEventAction::Unknown};
        }
        auto it = event_aliases_.find(scoped_key);
        if (it != event_aliases_.end()) {
            if (case_sensitive && raw_action != norm) {
                return EventAliasResult{AliasLookupStatus::NotFound, "", CanonicalEventAction::Unknown};
            }
            return EventAliasResult{AliasLookupStatus::Found, it->second, action_from_name(it->second)};
        }
    }

    const std::string global_key = "global::" + normalize_key(raw_action, false);
    if (ambiguous_event_aliases_.contains(global_key)) {
        return EventAliasResult{AliasLookupStatus::Ambiguous, "", CanonicalEventAction::Unknown};
    }
    auto it = event_aliases_.find(global_key);
    if (it != event_aliases_.end()) {
        return EventAliasResult{AliasLookupStatus::Found, it->second, action_from_name(it->second)};
    }
    return EventAliasResult{AliasLookupStatus::NotFound, "", CanonicalEventAction::Unknown};
}

SchemaRegistry::SideAliasResult SchemaRegistry::resolve_side(const std::string& source_id,
                                                             const std::string& raw_side,
                                                             bool case_sensitive) const {
    (void)case_sensitive;
    if (!source_id.empty()) {
        const std::string scoped_key = source_id + "::" + normalize_key(raw_side, false);
        if (ambiguous_side_aliases_.contains(scoped_key)) {
            return SideAliasResult{AliasLookupStatus::Ambiguous, CanonicalSide::Unknown};
        }
        auto it = side_aliases_.find(scoped_key);
        if (it != side_aliases_.end()) {
            return SideAliasResult{AliasLookupStatus::Found, it->second};
        }
    }

    const std::string global_key = "global::" + normalize_key(raw_side, false);
    if (ambiguous_side_aliases_.contains(global_key)) {
        return SideAliasResult{AliasLookupStatus::Ambiguous, CanonicalSide::Unknown};
    }
    auto it = side_aliases_.find(global_key);
    if (it != side_aliases_.end()) {
        return SideAliasResult{AliasLookupStatus::Found, it->second};
    }
    return SideAliasResult{AliasLookupStatus::NotFound, CanonicalSide::Unknown};
}

} // namespace lob::ingestion::validation
