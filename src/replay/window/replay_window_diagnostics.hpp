#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "replay/window/replay_window_result.hpp"

namespace lob::replay::window {

class ReplayWindowDiagnosticsCollector {
public:
    void add(ReplayWindowDiagnostic diagnostic);

    void record(
        ReplayWindowDiagnosticCode code,
        DiagnosticSeverity severity,
        std::string message,
        std::optional<std::uint64_t> event_index = std::nullopt,
        std::string event_id = {},
        std::string source_id = {},
        std::string instrument_id = {},
        std::string field_name = {});

    [[nodiscard]] const std::vector<ReplayWindowDiagnostic>& diagnostics() const noexcept;
    [[nodiscard]] std::uint64_t info_count() const noexcept;
    [[nodiscard]] std::uint64_t warning_count() const noexcept;
    [[nodiscard]] std::uint64_t error_count() const noexcept;
    [[nodiscard]] std::uint64_t fatal_count() const noexcept;
    [[nodiscard]] bool has_errors() const noexcept;
    [[nodiscard]] bool has_fatal() const noexcept;
    [[nodiscard]] const std::map<std::string, std::uint64_t>& counts_by_code() const noexcept;

    void populate_summary(ReplayWindowSummary& summary) const;
    void clear() noexcept;

private:
    std::vector<ReplayWindowDiagnostic> diagnostics_;
    std::uint64_t info_count_{0};
    std::uint64_t warning_count_{0};
    std::uint64_t error_count_{0};
    std::uint64_t fatal_count_{0};
    std::map<std::string, std::uint64_t> counts_by_code_;
};

} // namespace lob::replay::window
