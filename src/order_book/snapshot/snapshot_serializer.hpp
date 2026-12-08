#pragma once

#include <filesystem>
#include <string>

#include "order_book/snapshot/book_snapshot.hpp"

namespace lob::order_book::snapshot {

/// Deterministic canonical JSON serializer with SHA-256 integrity checksum
/// and atomic temp-file + rename persistence.
class SnapshotSerializer {
public:
    static std::string compute_checksum(const BookSnapshot& snapshot);
    static std::string to_canonical_json(const BookSnapshot& snapshot);

    SnapshotOpResult save(
        BookSnapshot& snapshot,
        const std::filesystem::path& path,
        bool overwrite = false) const;
};

} // namespace lob::order_book::snapshot
