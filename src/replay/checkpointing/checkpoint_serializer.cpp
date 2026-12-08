#include "replay/checkpointing/checkpoint_serializer.hpp"

#include <array>
#include <cstring>
#include <limits>
#include <nlohmann/json.hpp>

namespace lob::replay::checkpointing {

using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::Result;
using lob::ingestion::sources::SourceError;
using lob::replay::clock::ReplayClockState;
using lob::replay::clock::ReplayMode;
using lob::replay::clock::ReplaySpeed;

namespace {

constexpr std::array<std::uint8_t, 8> kMagicHeader = {'L', 'O', 'B', 'C', 'K', 'P', 'T', '1'};
constexpr std::size_t kMaxStringLen = 65536;
constexpr std::size_t kMaxInstruments = 100000;
constexpr std::size_t kMaxLevelsPerSide = 1000000;
constexpr std::size_t kMaxOrdersPerLevel = 10000000;

class ByteWriter {
public:
    void write_bytes(const void* data, std::size_t size) {
        const auto* ptr = static_cast<const std::uint8_t*>(data);
        buffer_.insert(buffer_.end(), ptr, ptr + size);
    }

    void write_u8(std::uint8_t v) { buffer_.push_back(v); }

    void write_u32(std::uint32_t v) {
        for (int i = 0; i < 4; ++i) {
            buffer_.push_back(static_cast<std::uint8_t>((v >> (i * 8)) & 0xFFU));
        }
    }

    void write_u64(std::uint64_t v) {
        for (int i = 0; i < 8; ++i) {
            buffer_.push_back(static_cast<std::uint8_t>((v >> (i * 8)) & 0xFFU));
        }
    }

    void write_i64(std::int64_t v) {
        write_u64(static_cast<std::uint64_t>(v));
    }

    bool write_string(std::string_view s) {
        if (s.size() > kMaxStringLen || s.size() > std::numeric_limits<std::uint32_t>::max()) {
            return false;
        }
        write_u32(static_cast<std::uint32_t>(s.size()));
        if (!s.empty()) {
            write_bytes(s.data(), s.size());
        }
        return true;
    }

    std::vector<std::uint8_t> take() { return std::move(buffer_); }

private:
    std::vector<std::uint8_t> buffer_;
};

class ByteReader {
public:
    explicit ByteReader(const std::vector<std::uint8_t>& buf) : buf_(buf) {}

    [[nodiscard]] std::size_t remaining() const noexcept { return buf_.size() - offset_; }
    [[nodiscard]] bool at_end() const noexcept { return offset_ == buf_.size(); }

    bool read_bytes(void* out, std::size_t size) {
        if (remaining() < size) {
            return false;
        }
        if (size > 0) {
            std::memcpy(out, buf_.data() + offset_, size);
            offset_ += size;
        }
        return true;
    }

    bool read_u8(std::uint8_t& out) {
        if (remaining() < 1) {
            return false;
        }
        out = buf_[offset_++];
        return true;
    }

    bool read_u32(std::uint32_t& out) {
        if (remaining() < 4) {
            return false;
        }
        std::uint32_t v = 0;
        for (int i = 0; i < 4; ++i) {
            v |= static_cast<std::uint32_t>(buf_[offset_++]) << (i * 8);
        }
        out = v;
        return true;
    }

    bool read_u64(std::uint64_t& out) {
        if (remaining() < 8) {
            return false;
        }
        std::uint64_t v = 0;
        for (int i = 0; i < 8; ++i) {
            v |= static_cast<std::uint64_t>(buf_[offset_++]) << (i * 8);
        }
        out = v;
        return true;
    }

    bool read_i64(std::int64_t& out) {
        std::uint64_t raw = 0;
        if (!read_u64(raw)) {
            return false;
        }
        out = static_cast<std::int64_t>(raw);
        return true;
    }

    bool read_string(std::string& out) {
        std::uint32_t len = 0;
        if (!read_u32(len)) {
            return false;
        }
        if (len > kMaxStringLen || remaining() < len) {
            return false;
        }
        out.resize(len);
        if (len > 0) {
            std::memcpy(out.data(), buf_.data() + offset_, len);
            offset_ += len;
        }
        return true;
    }

private:
    const std::vector<std::uint8_t>& buf_;
    std::size_t offset_{0};
};

SourceError make_parse_error(std::string msg) {
    return SourceError{
        "CHECKPOINT_PARSE_ERROR",
        ErrorCategory::Parsing,
        ErrorSeverity::FatalSource,
        "checkpoint_serializer",
        "",
        std::nullopt,
        std::nullopt,
        std::move(msg)};
}

bool write_levels(ByteWriter& w, const std::vector<PriceLevelSnapshot>& levels) {
    if (levels.size() > kMaxLevelsPerSide || levels.size() > std::numeric_limits<std::uint32_t>::max()) {
        return false;
    }
    w.write_u32(static_cast<std::uint32_t>(levels.size()));
    for (const auto& lvl : levels) {
        w.write_i64(lvl.price_ticks);
        if (lvl.orders.size() > kMaxOrdersPerLevel ||
            lvl.orders.size() > std::numeric_limits<std::uint32_t>::max()) {
            return false;
        }
        w.write_u32(static_cast<std::uint32_t>(lvl.orders.size()));
        for (const auto& ord : lvl.orders) {
            w.write_u64(ord.order_id);
            w.write_u8(ord.side);
            w.write_i64(ord.price_ticks);
            w.write_u64(ord.remaining_qty);
            w.write_u64(ord.queue_seq);
        }
    }
    return true;
}

bool read_levels(ByteReader& r, std::vector<PriceLevelSnapshot>& levels) {
    std::uint32_t level_count = 0;
    if (!r.read_u32(level_count)) {
        return false;
    }
    // Each PriceLevelSnapshot has at least 8 (price_ticks) + 4 (order_count) = 12 bytes
    if (level_count > kMaxLevelsPerSide || r.remaining() < static_cast<std::size_t>(level_count) * 12) {
        return false;
    }
    levels.resize(level_count);
    for (std::uint32_t i = 0; i < level_count; ++i) {
        auto& lvl = levels[i];
        if (!r.read_i64(lvl.price_ticks)) {
            return false;
        }
        std::uint32_t order_count = 0;
        if (!r.read_u32(order_count)) {
            return false;
        }
        // Each BookOrderSnapshot is 8 + 1 + 8 + 8 + 8 = 33 bytes
        if (order_count > kMaxOrdersPerLevel ||
            r.remaining() < static_cast<std::size_t>(order_count) * 33) {
            return false;
        }
        lvl.orders.resize(order_count);
        for (std::uint32_t j = 0; j < order_count; ++j) {
            auto& ord = lvl.orders[j];
            if (!r.read_u64(ord.order_id) ||
                !r.read_u8(ord.side) ||
                !r.read_i64(ord.price_ticks) ||
                !r.read_u64(ord.remaining_qty) ||
                !r.read_u64(ord.queue_seq)) {
                return false;
            }
        }
    }
    return true;
}

std::string completion_status_to_str(CheckpointCompletionStatus s) {
    return to_string(s);
}

bool parse_completion_status(const std::string& s, CheckpointCompletionStatus& out) {
    if (s == "InProgress") {
        out = CheckpointCompletionStatus::InProgress;
        return true;
    }
    if (s == "Complete") {
        out = CheckpointCompletionStatus::Complete;
        return true;
    }
    if (s == "Failed") {
        out = CheckpointCompletionStatus::Failed;
        return true;
    }
    return false;
}

std::string clock_state_to_str(ReplayClockState s) {
    switch (s) {
        case ReplayClockState::Initialized: return "Initialized";
        case ReplayClockState::Running: return "Running";
        case ReplayClockState::Paused: return "Paused";
        case ReplayClockState::Completed: return "Completed";
        case ReplayClockState::Stopped: return "Stopped";
    }
    return "Initialized";
}

bool parse_clock_state(const std::string& s, ReplayClockState& out) {
    if (s == "Initialized") { out = ReplayClockState::Initialized; return true; }
    if (s == "Running") { out = ReplayClockState::Running; return true; }
    if (s == "Paused") { out = ReplayClockState::Paused; return true; }
    if (s == "Completed") { out = ReplayClockState::Completed; return true; }
    if (s == "Stopped") { out = ReplayClockState::Stopped; return true; }
    return false;
}

} // namespace

Result<std::vector<std::uint8_t>> BinaryCheckpointSerializer::serialize_state(
    const CheckpointState& state) const {
    ByteWriter w;
    w.write_bytes(kMagicHeader.data(), kMagicHeader.size());
    w.write_u32(kFormatVersion);

    // BookSnapshot
    w.write_u32(state.book.schema_version);
    if (state.book.instruments.size() > kMaxInstruments ||
        state.book.instruments.size() > std::numeric_limits<std::uint32_t>::max()) {
        return Result<std::vector<std::uint8_t>>::failure(
            make_parse_error("Instrument count exceeds serialization limit"));
    }
    w.write_u32(static_cast<std::uint32_t>(state.book.instruments.size()));
    for (const auto& inst : state.book.instruments) {
        if (!w.write_string(inst.instrument_id)) {
            return Result<std::vector<std::uint8_t>>::failure(
                make_parse_error("Instrument ID exceeds max string length"));
        }
        w.write_u64(inst.book_version);
        if (!write_levels(w, inst.bids) || !write_levels(w, inst.asks)) {
            return Result<std::vector<std::uint8_t>>::failure(
                make_parse_error("Price level or order count exceeds serialization limit"));
        }
    }

    // ReplayClockSnapshot
    w.write_i64(state.clock.simulation_timestamp_ns);
    w.write_u8(static_cast<std::uint8_t>(state.clock.mode));
    w.write_i64(static_cast<std::int64_t>(state.clock.speed.numerator));
    w.write_i64(static_cast<std::int64_t>(state.clock.speed.denominator));
    w.write_u8(static_cast<std::uint8_t>(state.clock.state));

    // ReplayPositionSnapshot
    w.write_u64(state.position.last_processed_ordinal);
    w.write_u64(state.position.next_selected_cursor);
    w.write_u64(state.position.selected_stream_position);
    w.write_u64(state.position.processed_event_count);
    if (!w.write_string(state.position.dataset_id) ||
        !w.write_string(state.position.window_fingerprint)) {
        return Result<std::vector<std::uint8_t>>::failure(
            make_parse_error("Position metadata string exceeds max length"));
    }

    return Result<std::vector<std::uint8_t>>::success(w.take());
}

Result<CheckpointState> BinaryCheckpointSerializer::deserialize_state(
    const std::vector<std::uint8_t>& bytes) const {
    ByteReader r(bytes);

    std::array<std::uint8_t, 8> magic{};
    if (!r.read_bytes(magic.data(), magic.size()) || magic != kMagicHeader) {
        return Result<CheckpointState>::failure(
            make_parse_error("Invalid or truncated checkpoint magic header"));
    }

    std::uint32_t version = 0;
    if (!r.read_u32(version)) {
        return Result<CheckpointState>::failure(
            make_parse_error("Truncated checkpoint format version"));
    }
    if (version != kFormatVersion) {
        return Result<CheckpointState>::failure(
            make_parse_error("Unsupported checkpoint format version: " + std::to_string(version)));
    }

    CheckpointState state;

    // BookSnapshot
    if (!r.read_u32(state.book.schema_version)) {
        return Result<CheckpointState>::failure(make_parse_error("Truncated book schema version"));
    }
    std::uint32_t inst_count = 0;
    if (!r.read_u32(inst_count)) {
        return Result<CheckpointState>::failure(make_parse_error("Truncated instrument count"));
    }
    // Each instrument has at least 4 (id_len) + 8 (book_version) + 4 (bids) + 4 (asks) = 20 bytes
    if (inst_count > kMaxInstruments || r.remaining() < static_cast<std::size_t>(inst_count) * 20) {
        return Result<CheckpointState>::failure(
            make_parse_error("Instrument count exceeds bounds or payload is truncated"));
    }
    state.book.instruments.resize(inst_count);
    for (std::uint32_t i = 0; i < inst_count; ++i) {
        auto& inst = state.book.instruments[i];
        if (!r.read_string(inst.instrument_id) ||
            !r.read_u64(inst.book_version) ||
            !read_levels(r, inst.bids) ||
            !read_levels(r, inst.asks)) {
            return Result<CheckpointState>::failure(
                make_parse_error("Corrupt or truncated instrument book snapshot"));
        }
    }

    // ReplayClockSnapshot
    std::uint8_t mode_raw = 0;
    std::uint8_t state_raw = 0;
    std::int64_t speed_num = 1;
    std::int64_t speed_den = 1;
    if (!r.read_i64(state.clock.simulation_timestamp_ns) ||
        !r.read_u8(mode_raw) ||
        !r.read_i64(speed_num) ||
        !r.read_i64(speed_den) ||
        !r.read_u8(state_raw)) {
        return Result<CheckpointState>::failure(
            make_parse_error("Truncated replay clock snapshot"));
    }
    state.clock.mode = static_cast<ReplayMode>(mode_raw);
    state.clock.speed = ReplaySpeed{
        static_cast<std::uint64_t>(speed_num),
        static_cast<std::uint64_t>(speed_den)};
    state.clock.state = static_cast<ReplayClockState>(state_raw);

    // ReplayPositionSnapshot
    if (!r.read_u64(state.position.last_processed_ordinal) ||
        !r.read_u64(state.position.next_selected_cursor) ||
        !r.read_u64(state.position.selected_stream_position) ||
        !r.read_u64(state.position.processed_event_count) ||
        !r.read_string(state.position.dataset_id) ||
        !r.read_string(state.position.window_fingerprint)) {
        return Result<CheckpointState>::failure(
            make_parse_error("Truncated replay position snapshot"));
    }

    if (!r.at_end()) {
        return Result<CheckpointState>::failure(
            make_parse_error("Trailing bytes detected after checkpoint payload"));
    }

    return Result<CheckpointState>::success(std::move(state));
}

std::string BinaryCheckpointSerializer::serialize_manifest_json(const CheckpointMetadata& metadata) {
    nlohmann::json j;
    j["checkpoint_id"] = metadata.checkpoint_id;
    j["format_version"] = metadata.format_version;
    j["creation_status"] = completion_status_to_str(metadata.creation_status);
    j["creation_wall_ns"] = metadata.creation_wall_ns;
    j["sequence_number"] = metadata.sequence_number;

    j["dataset_id"] = metadata.dataset_id;
    j["dataset_fingerprint"] = metadata.dataset_fingerprint;
    j["source_ids"] = metadata.source_ids;
    j["instrument_ids"] = metadata.instrument_ids;

    j["replay_run_id"] = metadata.replay_run_id;
    j["replay_config_fingerprint"] = metadata.replay_config_fingerprint;
    j["ordering_policy_id"] = metadata.ordering_policy_id;
    j["ordering_config_fingerprint"] = metadata.ordering_config_fingerprint;
    j["window_config_fingerprint"] = metadata.window_config_fingerprint;

    j["last_processed_ordinal"] = metadata.last_processed_ordinal;
    j["next_event_ordinal"] = metadata.next_event_ordinal;
    j["total_events_processed"] = metadata.total_events_processed;
    j["simulation_timestamp_ns"] = metadata.simulation_timestamp_ns;
    j["replay_state"] = clock_state_to_str(metadata.replay_state);

    j["book_schema_version"] = metadata.book_schema_version;
    j["book_state_version"] = metadata.book_state_version;
    j["bid_levels"] = metadata.bid_levels;
    j["ask_levels"] = metadata.ask_levels;
    j["resting_orders"] = metadata.resting_orders;

    j["payload_size_bytes"] = metadata.payload_size_bytes;
    j["payload_sha256"] = metadata.payload_sha256;
    j["metadata_sha256"] = metadata.metadata_sha256;

    return j.dump(2);
}

Result<CheckpointMetadata> BinaryCheckpointSerializer::deserialize_manifest_json(
    std::string_view json_text) {
    try {
        auto j = nlohmann::json::parse(json_text.begin(), json_text.end());
        CheckpointMetadata m;
        m.checkpoint_id = j.at("checkpoint_id").get<std::string>();
        m.format_version = j.at("format_version").get<std::uint32_t>();
        if (!parse_completion_status(j.at("creation_status").get<std::string>(), m.creation_status)) {
            return Result<CheckpointMetadata>::failure(make_parse_error("Invalid creation_status in manifest"));
        }
        m.creation_wall_ns = j.at("creation_wall_ns").get<std::int64_t>();
        m.sequence_number = j.at("sequence_number").get<std::uint64_t>();

        m.dataset_id = j.value("dataset_id", "");
        m.dataset_fingerprint = j.value("dataset_fingerprint", "");
        m.source_ids = j.value("source_ids", std::vector<std::string>{});
        m.instrument_ids = j.value("instrument_ids", std::vector<std::string>{});

        m.replay_run_id = j.value("replay_run_id", "");
        m.replay_config_fingerprint = j.value("replay_config_fingerprint", "");
        m.ordering_policy_id = j.value("ordering_policy_id", "");
        m.ordering_config_fingerprint = j.value("ordering_config_fingerprint", "");
        m.window_config_fingerprint = j.value("window_config_fingerprint", "");

        m.last_processed_ordinal = j.at("last_processed_ordinal").get<std::uint64_t>();
        m.next_event_ordinal = j.at("next_event_ordinal").get<std::uint64_t>();
        m.total_events_processed = j.at("total_events_processed").get<std::uint64_t>();
        m.simulation_timestamp_ns = j.at("simulation_timestamp_ns").get<std::int64_t>();
        if (!parse_clock_state(j.value("replay_state", "Initialized"), m.replay_state)) {
            return Result<CheckpointMetadata>::failure(make_parse_error("Invalid replay_state in manifest"));
        }

        m.book_schema_version = j.value("book_schema_version", 1U);
        m.book_state_version = j.value("book_state_version", 0ULL);
        m.bid_levels = j.value("bid_levels", 0ULL);
        m.ask_levels = j.value("ask_levels", 0ULL);
        m.resting_orders = j.value("resting_orders", 0ULL);

        m.payload_size_bytes = j.at("payload_size_bytes").get<std::uint64_t>();
        m.payload_sha256 = j.value("payload_sha256", "");
        m.metadata_sha256 = j.value("metadata_sha256", "");

        return Result<CheckpointMetadata>::success(std::move(m));
    } catch (const std::exception& ex) {
        return Result<CheckpointMetadata>::failure(
            make_parse_error(std::string("Failed to parse manifest.json: ") + ex.what()));
    }
}

std::string BinaryCheckpointSerializer::serialize_integrity_json(const CheckpointMetadata& metadata) {
    nlohmann::json j;
    j["checkpoint_id"] = metadata.checkpoint_id;
    j["format_version"] = metadata.format_version;
    j["payload_size_bytes"] = metadata.payload_size_bytes;
    j["payload_sha256"] = metadata.payload_sha256;
    j["metadata_sha256"] = metadata.metadata_sha256;
    return j.dump(2);
}

Result<std::pair<std::string, std::string>> BinaryCheckpointSerializer::deserialize_integrity_json(
    std::string_view json_text) {
    try {
        auto j = nlohmann::json::parse(json_text.begin(), json_text.end());
        std::string payload_sha = j.at("payload_sha256").get<std::string>();
        std::string metadata_sha = j.value("metadata_sha256", "");
        return Result<std::pair<std::string, std::string>>::success(
            std::make_pair(std::move(payload_sha), std::move(metadata_sha)));
    } catch (const std::exception& ex) {
        return Result<std::pair<std::string, std::string>>::failure(
            make_parse_error(std::string("Failed to parse integrity.json: ") + ex.what()));
    }
}

} // namespace lob::replay::checkpointing
