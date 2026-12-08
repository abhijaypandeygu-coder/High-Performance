#pragma once

#include "order_book/snapshot/book_snapshot.hpp"

namespace lob::order_book::snapshot {

/// Validates schema compatibility, side ordering, price uniqueness,
/// order uniqueness, checked aggregate sums, and queue consistency.
class SnapshotValidator {
public:
    SnapshotValidationResult validate(const BookSnapshot& snapshot) const;
};

} // namespace lob::order_book::snapshot
