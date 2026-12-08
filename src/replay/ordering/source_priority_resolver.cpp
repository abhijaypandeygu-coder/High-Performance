#include "replay/ordering/source_priority_resolver.hpp"

namespace lob::replay::ordering {

SourcePriorityResolver::SourcePriorityResolver(const OrderingConfiguration& config)
    : unknown_policy_(config.unknown_source_policy),
      default_priority_(config.default_unknown_source_priority),
      priority_table_(config.source_priorities.begin(), config.source_priorities.end()) {}

SourcePriorityResolution SourcePriorityResolver::resolve(const std::string& source_id) const {
    SourcePriorityResolution res;
    res.source_id = source_id;

    const auto it = priority_table_.find(source_id);
    if (it != priority_table_.end()) {
        res.known_source = true;
        res.accepted = true;
        res.unresolved = false;
        res.fail_fast = false;
        res.priority = it->second;
        return res;
    }

    res.known_source = false;
    res.priority = default_priority_;

    switch (unknown_policy_) {
        case UnknownSourcePolicy::AssignDefaultPriority:
            res.accepted = true;
            res.unresolved = false;
            res.fail_fast = false;
            break;
        case UnknownSourcePolicy::Reject:
            res.accepted = false;
            res.unresolved = false;
            res.fail_fast = false;
            break;
        case UnknownSourcePolicy::Unresolved:
            res.accepted = false;
            res.unresolved = true;
            res.fail_fast = false;
            break;
        case UnknownSourcePolicy::FailFast:
            res.accepted = false;
            res.unresolved = false;
            res.fail_fast = true;
            break;
    }

    return res;
}

std::optional<std::int32_t> SourcePriorityResolver::lookup_priority(const std::string& source_id) const {
    const auto it = priority_table_.find(source_id);
    if (it == priority_table_.end()) {
        return std::nullopt;
    }
    return it->second;
}

bool SourcePriorityResolver::is_known_source(const std::string& source_id) const {
    return priority_table_.find(source_id) != priority_table_.end();
}

} // namespace lob::replay::ordering
