#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <variant>

namespace lob::ingestion::sources {

enum class ErrorCategory {
    Configuration,
    FileAccess,
    Parsing,
    Schema,
    Provider,
    Authentication,
    Network,
    InstrumentMapping,
    Resource,
    Internal
};

enum class ErrorSeverity {
    RecoverableRecord,
    TemporaryProvider,
    FatalSource,
    ConfigurationIntervention
};

struct SourceError {
    std::string code;
    ErrorCategory category{ErrorCategory::Internal};
    ErrorSeverity severity{ErrorSeverity::FatalSource};
    std::string source_id;
    std::string context;
    std::optional<std::uint64_t> batch_index;
    std::optional<std::uint64_t> record_index;
    std::string message;

    [[nodiscard]] bool recoverable() const noexcept {
        return severity == ErrorSeverity::RecoverableRecord ||
               severity == ErrorSeverity::TemporaryProvider;
    }
};

inline std::string to_string(ErrorCategory category) {
    switch (category) {
        case ErrorCategory::Configuration: return "Configuration";
        case ErrorCategory::FileAccess: return "FileAccess";
        case ErrorCategory::Parsing: return "Parsing";
        case ErrorCategory::Schema: return "Schema";
        case ErrorCategory::Provider: return "Provider";
        case ErrorCategory::Authentication: return "Authentication";
        case ErrorCategory::Network: return "Network";
        case ErrorCategory::InstrumentMapping: return "InstrumentMapping";
        case ErrorCategory::Resource: return "Resource";
        case ErrorCategory::Internal: return "Internal";
    }
    return "Unknown";
}

inline std::string to_string(ErrorSeverity severity) {
    switch (severity) {
        case ErrorSeverity::RecoverableRecord: return "RecoverableRecord";
        case ErrorSeverity::TemporaryProvider: return "TemporaryProvider";
        case ErrorSeverity::FatalSource: return "FatalSource";
        case ErrorSeverity::ConfigurationIntervention: return "ConfigurationIntervention";
    }
    return "Unknown";
}

template <typename T>
class Result {
public:
    static Result<T> success(T value) {
        return Result<T>(std::move(value));
    }

    static Result<T> failure(SourceError error) {
        return Result<T>(std::move(error));
    }

    [[nodiscard]] bool ok() const noexcept {
        return std::holds_alternative<T>(data_);
    }

    explicit operator bool() const noexcept {
        return ok();
    }

    [[nodiscard]] const T& value() const& {
        return std::get<T>(data_);
    }

    [[nodiscard]] T& value() & {
        return std::get<T>(data_);
    }

    [[nodiscard]] T&& value() && {
        return std::get<T>(std::move(data_));
    }

    [[nodiscard]] const SourceError& error() const& {
        return std::get<SourceError>(data_);
    }

private:
    explicit Result(T value) : data_(std::move(value)) {}
    explicit Result(SourceError error) : data_(std::move(error)) {}

    std::variant<T, SourceError> data_;
};

template <>
class Result<void> {
public:
    static Result<void> success() {
        return Result<void>();
    }

    static Result<void> failure(SourceError error) {
        return Result<void>(std::move(error));
    }

    [[nodiscard]] bool ok() const noexcept {
        return !error_.has_value();
    }

    explicit operator bool() const noexcept {
        return ok();
    }

    [[nodiscard]] const SourceError& error() const& {
        return *error_;
    }

private:
    Result() = default;
    explicit Result(SourceError error) : error_(std::move(error)) {}

    std::optional<SourceError> error_;
};

} // namespace lob::ingestion::sources
