#include "replay/ordering/ordering_diagnostics.hpp"

#include <utility>

namespace lob::replay::ordering {

void OrderingDiagnosticsCollector::add(OrderingDiagnostic diagnostic) {
    switch (diagnostic.severity) {
        case DiagnosticSeverity::Info:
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

void OrderingDiagnosticsCollector::record(
    OrderingDiagnosticCode code,
    DiagnosticSeverity severity,
    std::string message,
    std::optional<std::uint64_t> input_ordinal,
    std::string event_id,
    std::string source_id,
    std::string instrument_id,
    std::string scope_id) {
    OrderingDiagnostic diag;
    diag.code = code;
    diag.severity = severity;
    diag.message = std::move(message);
    diag.input_ordinal = input_ordinal;
    diag.event_id = std::move(event_id);
    diag.source_id = std::move(source_id);
    diag.instrument_id = std::move(instrument_id);
    diag.scope_id = std::move(scope_id);
    add(std::move(diag));
}

const std::vector<OrderingDiagnostic>& OrderingDiagnosticsCollector::diagnostics() const noexcept {
    return diagnostics_;
}

std::uint64_t OrderingDiagnosticsCollector::warning_count() const noexcept {
    return warning_count_;
}

std::uint64_t OrderingDiagnosticsCollector::error_count() const noexcept {
    return error_count_;
}

std::uint64_t OrderingDiagnosticsCollector::fatal_count() const noexcept {
    return fatal_count_;
}

bool OrderingDiagnosticsCollector::has_fatal() const noexcept {
    return fatal_count_ > 0;
}

const std::map<std::string, std::uint64_t>& OrderingDiagnosticsCollector::counts_by_code() const noexcept {
    return counts_by_code_;
}

void OrderingDiagnosticsCollector::populate_summary(OrderingSummary& summary) const {
    summary.warning_count = warning_count_;
    summary.error_count = error_count_;
    summary.fatal_count = fatal_count_;
    summary.diagnostics_by_code = counts_by_code_;
}

void OrderingDiagnosticsCollector::clear() noexcept {
    diagnostics_.clear();
    warning_count_ = 0;
    error_count_ = 0;
    fatal_count_ = 0;
    counts_by_code_.clear();
}

} // namespace lob::replay::ordering
