#include "replay/dispatch/invalid_event_quarantine.hpp"

#include <nlohmann/json.hpp>

#include <chrono>
#include <fstream>
#include <sstream>

namespace lob::replay::dispatch {

namespace {

using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::Result;
using lob::ingestion::sources::SourceError;

std::int64_t now_utc_ns() {
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    return std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
}

SourceError make_io_error(std::string code, std::string message) {
    SourceError err;
    err.code = std::move(code);
    err.category = ErrorCategory::FileAccess;
    err.severity = ErrorSeverity::RecoverableRecord;
    err.context = "InvalidEventQuarantine";
    err.message = std::move(message);
    return err;
}

CanonicalEventType parse_event_type(const std::string& str) {
    if (str == "AddOrder") return CanonicalEventType::AddOrder;
    if (str == "CancelOrder") return CanonicalEventType::CancelOrder;
    if (str == "ModifyOrder") return CanonicalEventType::ModifyOrder;
    if (str == "Trade") return CanonicalEventType::Trade;
    if (str == "DepthSnapshot") return CanonicalEventType::DepthSnapshot;
    return CanonicalEventType::Unknown;
}

nlohmann::json record_to_json(const InvalidEventRecord& rec) {
    return nlohmann::json{
        {"event_id", rec.event_id},
        {"replay_sequence", rec.replay_sequence},
        {"instrument_id", rec.instrument_id},
        {"event_type", lob::ingestion::event_normalization::to_string(rec.event_type)},
        {"timestamp_ns", rec.timestamp_ns},
        {"failure_reason", rec.failure_reason},
        {"error_code", rec.error_code},
        {"source_id", rec.source_id},
        {"raw_payload_json", rec.raw_payload_json},
        {"quarantined_at_utc_ns", rec.quarantined_at_utc_ns}
    };
}

InvalidEventRecord record_from_json(const nlohmann::json& j) {
    InvalidEventRecord rec;
    rec.event_id = j.value("event_id", std::string{});
    rec.replay_sequence = j.value("replay_sequence", std::uint64_t{0});
    rec.instrument_id = j.value("instrument_id", std::string{});
    rec.event_type = parse_event_type(j.value("event_type", std::string{"Unknown"}));
    rec.timestamp_ns = j.value("timestamp_ns", std::int64_t{0});
    rec.failure_reason = j.value("failure_reason", std::string{});
    rec.error_code = j.value("error_code", std::string{});
    rec.source_id = j.value("source_id", std::string{});
    rec.raw_payload_json = j.value("raw_payload_json", std::string{});
    rec.quarantined_at_utc_ns = j.value("quarantined_at_utc_ns", std::int64_t{0});
    return rec;
}

} // namespace

InvalidEventQuarantine::InvalidEventQuarantine(std::string quarantine_directory,
                                               std::string run_id)
    : quarantine_directory_(std::move(quarantine_directory)),
      run_id_(run_id.empty() ? "default_dispatch_run" : std::move(run_id)),
      created_at_utc_ns_(now_utc_ns()) {}

std::string InvalidEventQuarantine::run_directory() const {
    if (quarantine_directory_.empty()) {
        return {};
    }
    const auto dir = std::filesystem::path(quarantine_directory_) / ("run_" + run_id_);
    return dir.generic_string();
}

std::string InvalidEventQuarantine::events_file_path() const {
    if (quarantine_directory_.empty()) {
        return {};
    }
    const auto path = std::filesystem::path(run_directory()) / "invalid_events.jsonl";
    return path.generic_string();
}

std::string InvalidEventQuarantine::manifest_path() const {
    if (quarantine_directory_.empty()) {
        return {};
    }
    const auto path = std::filesystem::path(run_directory()) / "manifest.json";
    return path.generic_string();
}

std::string InvalidEventQuarantine::index_path() const {
    if (quarantine_directory_.empty()) {
        return {};
    }
    const auto path = std::filesystem::path(run_directory()) / "quarantine_index.json";
    return path.generic_string();
}

Result<void> InvalidEventQuarantine::ensure_directory_locked() {
    if (quarantine_directory_.empty() || dir_initialized_) {
        return Result<void>::success();
    }
    std::error_code ec;
    std::filesystem::create_directories(std::filesystem::path(run_directory()), ec);
    if (ec) {
        return Result<void>::failure(make_io_error(
            "QUARANTINE_DIR_CREATE_FAILED",
            "Failed to create quarantine directory '" + run_directory() + "': " + ec.message()));
    }
    dir_initialized_ = true;
    return Result<void>::success();
}

Result<void> InvalidEventQuarantine::append_record_to_disk_locked(
    const InvalidEventRecord& record) {
    if (quarantine_directory_.empty()) {
        return Result<void>::success();
    }
    auto dir_res = ensure_directory_locked();
    if (!dir_res.ok()) {
        return dir_res;
    }

    std::ofstream ofs(events_file_path(), std::ios::out | std::ios::app);
    if (!ofs.is_open()) {
        return Result<void>::failure(make_io_error(
            "QUARANTINE_WRITE_FAILED",
            "Failed to open quarantine events file: " + events_file_path()));
    }
    ofs << record_to_json(record).dump() << '\n';
    ofs.flush();
    if (!ofs.good()) {
        return Result<void>::failure(make_io_error(
            "QUARANTINE_WRITE_FAILED",
            "Failed to write record to quarantine events file: " + events_file_path()));
    }
    return Result<void>::success();
}

Result<void> InvalidEventQuarantine::write_manifest_and_index_locked() {
    if (quarantine_directory_.empty()) {
        return Result<void>::success();
    }
    auto dir_res = ensure_directory_locked();
    if (!dir_res.ok()) {
        return dir_res;
    }

    nlohmann::json manifest{
        {"schema_version", kSchemaVersion},
        {"run_id", run_id_},
        {"created_at_utc_ns", created_at_utc_ns_},
        {"updated_at_utc_ns", now_utc_ns()},
        {"total_quarantined", records_.size()},
        {"counts_by_reason", counts_by_reason_},
        {"events_file", "invalid_events.jsonl"},
        {"index_file", "quarantine_index.json"}
    };

    {
        std::ofstream mfs(manifest_path(), std::ios::out | std::ios::trunc);
        if (!mfs.is_open()) {
            return Result<void>::failure(make_io_error(
                "QUARANTINE_MANIFEST_WRITE_FAILED",
                "Failed to open manifest file: " + manifest_path()));
        }
        mfs << manifest.dump(2) << '\n';
        mfs.flush();
        if (!mfs.good()) {
            return Result<void>::failure(make_io_error(
                "QUARANTINE_MANIFEST_WRITE_FAILED",
                "Failed to write manifest file: " + manifest_path()));
        }
    }

    nlohmann::json by_event_id = nlohmann::json::object();
    nlohmann::json by_replay_sequence = nlohmann::json::object();
    nlohmann::json by_reason = nlohmann::json::object();

    for (std::size_t idx = 0; idx < records_.size(); ++idx) {
        const auto& rec = records_[idx];
        const std::string reason_key = rec.error_code.empty() ? rec.failure_reason : rec.error_code;
        if (!rec.event_id.empty()) {
            by_event_id[rec.event_id].push_back(idx);
        }
        by_replay_sequence[std::to_string(rec.replay_sequence)].push_back(idx);
        by_reason[reason_key].push_back(idx);
    }

    nlohmann::json index_doc{
        {"schema_version", kSchemaVersion},
        {"run_id", run_id_},
        {"total_records", records_.size()},
        {"by_event_id", by_event_id},
        {"by_replay_sequence", by_replay_sequence},
        {"by_reason", by_reason}
    };

    {
        std::ofstream ifs(index_path(), std::ios::out | std::ios::trunc);
        if (!ifs.is_open()) {
            return Result<void>::failure(make_io_error(
                "QUARANTINE_INDEX_WRITE_FAILED",
                "Failed to open index file: " + index_path()));
        }
        ifs << index_doc.dump(2) << '\n';
        ifs.flush();
        if (!ifs.good()) {
            return Result<void>::failure(make_io_error(
                "QUARANTINE_INDEX_WRITE_FAILED",
                "Failed to write index file: " + index_path()));
        }
    }

    return Result<void>::success();
}

Result<void> InvalidEventQuarantine::quarantine(const InvalidEventRecord& record) {
    std::lock_guard<std::mutex> lock(mutex_);

    InvalidEventRecord stored = record;
    if (stored.quarantined_at_utc_ns == 0) {
        stored.quarantined_at_utc_ns = now_utc_ns();
    }

    records_.push_back(stored);
    const std::string reason_key =
        stored.error_code.empty() ? stored.failure_reason : stored.error_code;
    ++counts_by_reason_[reason_key];

    if (!quarantine_directory_.empty()) {
        auto append_res = append_record_to_disk_locked(stored);
        if (!append_res.ok()) {
            return append_res;
        }
        auto meta_res = write_manifest_and_index_locked();
        if (!meta_res.ok()) {
            return meta_res;
        }
    }

    return Result<void>::success();
}

QuarantineSummary InvalidEventQuarantine::summary() const {
    std::lock_guard<std::mutex> lock(mutex_);
    QuarantineSummary s;
    s.run_id = run_id_;
    s.total_quarantined = records_.size();
    s.counts_by_reason = counts_by_reason_;
    s.quarantine_dir = run_directory();
    s.manifest_path = manifest_path();
    return s;
}

Result<void> InvalidEventQuarantine::flush() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (quarantine_directory_.empty()) {
        return Result<void>::success();
    }
    return write_manifest_and_index_locked();
}

Result<std::vector<InvalidEventRecord>> InvalidEventQuarantine::load_quarantined_events() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (quarantine_directory_.empty()) {
        return Result<std::vector<InvalidEventRecord>>::success(records_);
    }

    const std::string path = events_file_path();
    if (!std::filesystem::exists(path)) {
        return Result<std::vector<InvalidEventRecord>>::success(std::vector<InvalidEventRecord>{});
    }

    std::ifstream ifs(path);
    if (!ifs.is_open()) {
        return Result<std::vector<InvalidEventRecord>>::failure(make_io_error(
            "QUARANTINE_READ_FAILED",
            "Failed to open quarantine events file for reading: " + path));
    }

    std::vector<InvalidEventRecord> loaded;
    std::string line;
    std::size_t line_no = 0;
    while (std::getline(ifs, line)) {
        ++line_no;
        if (line.empty()) {
            continue;
        }
        try {
            const auto parsed = nlohmann::json::parse(line);
            loaded.push_back(record_from_json(parsed));
        } catch (const std::exception& ex) {
            return Result<std::vector<InvalidEventRecord>>::failure(make_io_error(
                "QUARANTINE_PARSE_FAILED",
                "Failed to parse JSONL line " + std::to_string(line_no) + ": " + ex.what()));
        }
    }

    return Result<std::vector<InvalidEventRecord>>::success(std::move(loaded));
}

std::vector<InvalidEventRecord> InvalidEventQuarantine::records() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return records_;
}

void InvalidEventQuarantine::reset() {
    std::lock_guard<std::mutex> lock(mutex_);
    records_.clear();
    counts_by_reason_.clear();
    created_at_utc_ns_ = now_utc_ns();
}

} // namespace lob::replay::dispatch
