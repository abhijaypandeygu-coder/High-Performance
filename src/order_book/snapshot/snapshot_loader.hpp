#pragma once

#include <filesystem>

#include "order_book/snapshot/book_snapshot.hpp"

namespace lob::order_book::snapshot {

/// Loads and verifies serialized snapshot JSON files without mutating any active book.
class SnapshotLoader {
public:
    LoadSnapshotResult load(const std::filesystem::path& path) const;
    LoadSnapshotResult parse_json_string(const std::string& json_text) const;
};

} // namespace lob::order_book::snapshot
