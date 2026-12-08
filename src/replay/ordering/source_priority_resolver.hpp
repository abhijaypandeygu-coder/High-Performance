#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>

#include "replay/ordering/ordering_config.hpp"
#include "replay/ordering/ordering_types.hpp"

namespace lob::replay::ordering {

struct SourcePriorityResolution {
    bool known_source{false};
    bool accepted{true};
    bool unresolved{false};
    bool fail_fast{false};
    std::int32_t priority{0};
    std::string source_id;
};

class SourcePriorityResolver {
public:
    explicit SourcePriorityResolver(const OrderingConfiguration& config);

    [[nodiscard]] SourcePriorityResolution resolve(const std::string& source_id) const;

    [[nodiscard]] std::optional<std::int32_t> lookup_priority(const std::string& source_id) const;

    [[nodiscard]] bool is_known_source(const std::string& source_id) const;

private:
    UnknownSourcePolicy unknown_policy_;
    std::int32_t default_priority_;
    std::unordered_map<std::string, std::int32_t> priority_table_;
};

} // namespace lob::replay::ordering
