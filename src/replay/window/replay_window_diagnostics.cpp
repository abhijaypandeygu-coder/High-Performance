#include "replay/window/replay_window_diagnostics.hpp"

#include <utility>

namespace lob::replay::window {

void ReplayWindowDiagnosticsCollector::add(ReplayWindowDiagnostic diagnostic) {
    switch (diagnostic.severity) {
        case DiagnosticSeverity::Info:
            ++info_count_;
            break;
        case DiagnosticSeverity::Warning:
            ++warning_count_;
            break;
        case DiagnosticSeverity::Error:
            ++error_count_;
            break;
        case DiagnosticSeverity::Fatal:
            ++fatal_count_;
            break;
    }

    ++counts_by_code_[to_string(diagnostic.code)];
    diagnostics_.push_back(std::move(diagnostic));
}

void ReplayWindowDiagnosticsCollector::record(
    ReplayWindowDiagnosticCode code,
    DiagnosticSeverity severity,
    std::string message,
    std::optional<std::uint64_t> event_index,
    std::string event_id,
    std::string source_id,
    std::string instrument_id,
    std::string field_name) {
    ReplayWindowDiagnostic diag;
    diag.code = code;
    diag.severity = severity;
    diag.message = std::move(message);
    diag.event_index = event_index;
    diag.event_id = std::move(event_id);
    diag.source_id = std::move(source_id);
    diag.instrument_id = std::move(instrument_id);
    diag.field_name = std::move(field_name);
    add(std::move(diag));
}

const std::vector<ReplayWindowDiagnostic>& ReplayWindowDiagnosticsCollector::diagnostics() const noexcept {
    return diagnostics_;
}

std::uint64_t ReplayWindowDiagnosticsCollector::info_count() const noexcept {
    return info_count_;
}

std::uint64_t ReplayWindowDiagnosticsCollector::warning_count() const noexcept {
    return warning_count_;
}

std::uint64_t ReplayWindowDiagnosticsCollector::error_count() const noexcept {
    return error_count_;
}

std::uint64_t ReplayWindowDiagnosticsCollector::fatal_count() const noexcept {
    return fatal_count_;
}

bool ReplayWindowDiagnosticsCollector::has_errors() const noexcept {
    return error_count_ > 0 || fatal_count_ > 0;
}

bool ReplayWindowDiagnosticsCollector::has_fatal() const noexcept {
    return fatal_count_ > 0;
}

const std::map<std::string, std::uint64_t>& ReplayWindowDiagnosticsCollector::counts_by_code() const noexcept {
    return counts_by_code_;
}

void ReplayWindowDiagnosticsCollector::populate_summary(ReplayWindowSummary& summary) const {
    summary.info_count = info_count_;
    summary.warning_count = warning_count_;
    summary.error_count = error_count_;
    summary.fatal_count = fatal_count_;
    summary.diagnostics_by_code = counts_by_code_;
}

void ReplayWindowDiagnosticsCollector::clear() noexcept {
    diagnostics_.clear();
    info_count_ = 0;
    warning_count_ = 0;
    error_count_ = 0;
    fatal_count_ = 0;
    counts_by_code_.clear();
}

} // namespace lob::replay::window
