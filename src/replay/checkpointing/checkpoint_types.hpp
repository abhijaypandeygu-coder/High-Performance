#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace lob::replay::checkpointing {

enum class CheckpointIntervalMode {
    EventCount,
    SimulationTime,
    Manual
};

enum class CheckpointFailurePolicy {
    ContinueAndLog,
    PauseAndReport,
    StopReplay
};

enum class CheckpointValidationStatus {
    Valid,
    ValidWithWarnings,
    Invalid,
    Incompatible,
    Incomplete,
    UnsupportedVersion
};

enum class CheckpointCompletionStatus {
    InProgress,
    Complete,
    Failed
};

inline std::string to_string(CheckpointIntervalMode mode) {
    switch (mode) {
        case CheckpointIntervalMode::EventCount: return "EventCount";
        case CheckpointIntervalMode::SimulationTime: return "SimulationTime";
        case CheckpointIntervalMode::Manual: return "Manual";
    }
    return "Unknown";
}

inline std::string to_string(CheckpointFailurePolicy policy) {
    switch (policy) {
        case CheckpointFailurePolicy::ContinueAndLog: return "ContinueAndLog";
        case CheckpointFailurePolicy::PauseAndReport: return "PauseAndReport";
        case CheckpointFailurePolicy::StopReplay: return "StopReplay";
    }
    return "Unknown";
}

inline std::string to_string(CheckpointValidationStatus status) {
    switch (status) {
        case CheckpointValidationStatus::Valid: return "Valid";
        case CheckpointValidationStatus::ValidWithWarnings: return "ValidWithWarnings";
        case CheckpointValidationStatus::Invalid: return "Invalid";
        case CheckpointValidationStatus::Incompatible: return "Incompatible";
        case CheckpointValidationStatus::Incomplete: return "Incomplete";
        case CheckpointValidationStatus::UnsupportedVersion: return "UnsupportedVersion";
    }
    return "Unknown";
}

inline std::string to_string(CheckpointCompletionStatus status) {
    switch (status) {
        case CheckpointCompletionStatus::InProgress: return "InProgress";
        case CheckpointCompletionStatus::Complete: return "Complete";
        case CheckpointCompletionStatus::Failed: return "Failed";
    }
    return "Unknown";
}

struct CheckpointConfig {
    bool enabled{true};
    std::string checkpoint_dir{"checkpoints"};
    CheckpointIntervalMode interval_mode{CheckpointIntervalMode::EventCount};
    std::uint64_t event_interval{10000};
    std::uint64_t simulation_time_interval_ns{1'000'000'000ULL};
    std::uint32_t max_retained_checkpoints{10};
    bool verify_on_write{true};
    bool verify_on_restore{true};
    bool strict_compatibility{true};
    CheckpointFailurePolicy failure_policy{CheckpointFailurePolicy::PauseAndReport};
    std::string fingerprint_sha256;
};

struct CheckpointRequest {
    std::string reason{"manual"};
    bool force{false};
    std::optional<std::string> custom_checkpoint_id;
};

struct CheckpointInfo {
    std::string checkpoint_id;
    std::string directory_path;
    std::uint32_t format_version{1};
    CheckpointCompletionStatus completion_status{CheckpointCompletionStatus::InProgress};
    std::uint64_t sequence_number{0};
    std::uint64_t last_processed_ordinal{0};
    std::int64_t simulation_timestamp_ns{0};
    std::uint64_t payload_size_bytes{0};
    std::string dataset_id;
};

struct CheckpointResult {
    bool created{false};
    CheckpointInfo info;
    std::string error_message;
};

struct CheckpointValidationResult {
    CheckpointValidationStatus status{CheckpointValidationStatus::Valid};
    bool is_valid{true};
    std::vector<std::string> errors;
    std::vector<std::string> warnings;
};

struct RestoreResult {
    bool restored{false};
    CheckpointInfo info;
    CheckpointValidationResult validation;
    std::uint64_t resume_from_ordinal{0};
    std::int64_t restored_simulation_timestamp_ns{0};
    std::string error_message;
};

struct ReplayCompatibilityContext {
    std::string dataset_id;
    std::string dataset_fingerprint;
    std::string replay_config_fingerprint;
    std::string ordering_policy_id;
    std::string ordering_config_fingerprint;
    std::string window_config_fingerprint;
    std::uint32_t book_schema_version{1};
};

} // namespace lob::replay::checkpointing
