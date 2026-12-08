#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "replay/ordering/ordering_types.hpp"

namespace lob::replay::ordering {

class OrderingDiagnosticsCollector {
public:
    void add(OrderingDiagnostic diagnostic);

    void record(
        OrderingDiagnosticCode code,
        DiagnosticSeverity severity,
        std::string message,
        std::optional<std::uint64_t> input_ordinal = std::nullopt,
        std::string event_id = {},
        std::string source_id = {},
        std::string instrument_id = {},
        std::string scope_id = {});

    [[nodiscard]] const std::vector<OrderingDiagnostic>& diagnostics() const noexcept;
    [[nodiscard]] std::uint64_t warning_count() const noexcept;
    [[nodiscard]] std::uint64_t error_count() const noexcept;
    [[nodiscard]] std::uint64_t fatal_count() const noexcept;
    [[nodiscard]] bool has_fatal() const noexcept;
    [[nodiscard]] const std::map<std::string, std::uint64_t>& counts_by_code() const noexcept;

    void populate_summary(OrderingSummary& summary) const;
    void clear() noexcept;

private:
    std::vector<OrderingDiagnostic> diagnostics_;
    std::uint64_t warning_count_{0};
    std::uint64_t error_count_{0};
    std::uint64_t fatal_count_{0};
    std::map<std::string, std::uint64_t> counts_by_code_;
};

} // namespace lob::replay::ordering
