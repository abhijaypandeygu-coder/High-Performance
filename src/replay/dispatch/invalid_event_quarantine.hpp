#pragma once

#include <cstdint>
#include <filesystem>
#include <map>
#include <mutex>
#include <string>
#include <vector>

#include "ingestion/sources/common/source_error.hpp"
#include "replay/dispatch/event_dispatch_interfaces.hpp"
#include "replay/dispatch/event_dispatch_types.hpp"

namespace lob::replay::dispatch {

class InvalidEventQuarantine : public IInvalidEventQuarantine {
public:
    static constexpr const char* kSchemaVersion = "1.0.0";

    explicit InvalidEventQuarantine(std::string quarantine_directory = "",
                                    std::string run_id = "default_dispatch_run");

    [[nodiscard]] lob::ingestion::sources::Result<void> quarantine(
        const InvalidEventRecord& record) override;

    [[nodiscard]] QuarantineSummary summary() const override;

    [[nodiscard]] lob::ingestion::sources::Result<void> flush() override;

    [[nodiscard]] lob::ingestion::sources::Result<std::vector<InvalidEventRecord>>
    load_quarantined_events() const;

    [[nodiscard]] std::vector<InvalidEventRecord> records() const;

    [[nodiscard]] bool is_persistent() const noexcept {
        return !quarantine_directory_.empty();
    }

    [[nodiscard]] std::string run_directory() const;
    [[nodiscard]] std::string events_file_path() const;
    [[nodiscard]] std::string manifest_path() const;
    [[nodiscard]] std::string index_path() const;

    void reset();

private:
    [[nodiscard]] lob::ingestion::sources::Result<void> ensure_directory_locked();
    [[nodiscard]] lob::ingestion::sources::Result<void> append_record_to_disk_locked(
        const InvalidEventRecord& record);
    [[nodiscard]] lob::ingestion::sources::Result<void> write_manifest_and_index_locked();

    std::string quarantine_directory_;
    std::string run_id_;
    std::int64_t created_at_utc_ns_{0};
    bool dir_initialized_{false};

    mutable std::mutex mutex_;
    std::vector<InvalidEventRecord> records_;
    std::map<std::string, std::uint64_t> counts_by_reason_;
};

} // namespace lob::replay::dispatch
