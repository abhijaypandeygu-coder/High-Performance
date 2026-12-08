#pragma once

#include "replay/clock/replay_clock_state.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace lob::replay::checkpointing {

struct BookOrderSnapshot {
    std::uint64_t order_id{0};
    std::uint8_t side{0}; // 0 = Bid, 1 = Ask
    std::int64_t price_ticks{0};
    std::uint64_t remaining_qty{0};
    std::uint64_t queue_seq{0};

    bool operator==(const BookOrderSnapshot&) const noexcept = default;
};

struct PriceLevelSnapshot {
    std::int64_t price_ticks{0};
    std::vector<BookOrderSnapshot> orders;

    bool operator==(const PriceLevelSnapshot&) const noexcept = default;
};

struct InstrumentBookSnapshot {
    std::string instrument_id;
    std::vector<PriceLevelSnapshot> bids;
    std::vector<PriceLevelSnapshot> asks;
    std::uint64_t book_version{0};

    bool operator==(const InstrumentBookSnapshot&) const noexcept = default;
};

struct BookSnapshot {
    std::uint32_t schema_version{1};
    std::vector<InstrumentBookSnapshot> instruments;

    bool operator==(const BookSnapshot&) const noexcept = default;
};

struct ReplayClockSnapshot {
    std::int64_t simulation_timestamp_ns{0};
    lob::replay::clock::ReplayMode mode{lob::replay::clock::ReplayMode::RealTime};
    lob::replay::clock::ReplaySpeed speed{1, 1};
    lob::replay::clock::ReplayClockState state{lob::replay::clock::ReplayClockState::Initialized};

    bool operator==(const ReplayClockSnapshot&) const noexcept = default;
};

struct ReplayPositionSnapshot {
    std::uint64_t last_processed_ordinal{0};
    std::uint64_t next_selected_cursor{0};
    std::uint64_t selected_stream_position{0};
    std::uint64_t processed_event_count{0};
    std::string dataset_id;
    std::string window_fingerprint;

    bool operator==(const ReplayPositionSnapshot&) const noexcept = default;
};

struct CheckpointState {
    BookSnapshot book;
    ReplayClockSnapshot clock;
    ReplayPositionSnapshot position;

    bool operator==(const CheckpointState&) const noexcept = default;
};

} // namespace lob::replay::checkpointing
