#include "order_book/snapshot/snapshot_validator.hpp"

#include <unordered_set>

namespace lob::order_book::snapshot {

namespace {

void validate_side(
    const std::vector<SnapshotPriceLevelRecord>& levels,
    sides::BookSide expected_side,
    std::unordered_set<core::OrderId>& seen_orders,
    SnapshotValidationResult& res) {
    std::unordered_set<core::PriceTick> seen_prices;

    for (std::size_t i = 0; i < levels.size(); ++i) {
        const auto& lvl = levels[i];
        ++res.checks_performed;
        if (lvl.side != expected_side) {
            ++res.checks_failed;
            res.issues.push_back({SnapshotOpError::ValidationFailed, expected_side, lvl.price,
                                  std::nullopt, "Price level side mismatch"});
        } else {
            ++res.checks_passed;
        }

        ++res.checks_performed;
        if (!seen_prices.insert(lvl.price).second) {
            ++res.checks_failed;
            res.issues.push_back({SnapshotOpError::ValidationFailed, expected_side, lvl.price,
                                  std::nullopt, "Duplicate price level"});
        } else {
            ++res.checks_passed;
        }

        if (i > 0) {
            ++res.checks_performed;
            const bool ordered = (expected_side == sides::BookSide::Bid)
                ? (levels[i - 1].price > lvl.price)
                : (levels[i - 1].price < lvl.price);
            if (!ordered) {
                ++res.checks_failed;
                res.issues.push_back({SnapshotOpError::ValidationFailed, expected_side, lvl.price,
                                      std::nullopt, "Price level ordering violation"});
            } else {
                ++res.checks_passed;
            }
        }

        ++res.checks_performed;
        if (lvl.order_count != lvl.orders.size()) {
            ++res.checks_failed;
            res.issues.push_back({SnapshotOpError::ValidationFailed, expected_side, lvl.price,
                                  std::nullopt, "Order count does not match orders.size()"});
        } else {
            ++res.checks_passed;
        }

        core::Quantity sum = 0;
        bool overflow = false;
        for (const auto& ord : lvl.orders) {
            ++res.checks_performed;
            if (ord.order_id == 0 || !seen_orders.insert(ord.order_id).second) {
                ++res.checks_failed;
                res.issues.push_back({SnapshotOpError::ValidationFailed, expected_side, lvl.price,
                                      ord.order_id, "Invalid or duplicate order_id"});
            } else {
                ++res.checks_passed;
            }

            ++res.checks_performed;
            if (ord.side != expected_side || ord.price != lvl.price || ord.remaining_quantity == 0) {
                ++res.checks_failed;
                res.issues.push_back({SnapshotOpError::ValidationFailed, expected_side, lvl.price,
                                      ord.order_id, "Order side/price/quantity invalid"});
            } else {
                ++res.checks_passed;
            }

            if (__builtin_add_overflow(sum, ord.remaining_quantity, &sum)) {
                overflow = true;
            }
        }

        ++res.checks_performed;
        if (overflow) {
            ++res.checks_failed;
            res.issues.push_back({SnapshotOpError::NumericOverflow, expected_side, lvl.price,
                                  std::nullopt, "Aggregate quantity overflow"});
        } else if (sum != lvl.aggregate_quantity) {
            ++res.checks_failed;
            res.issues.push_back({SnapshotOpError::ValidationFailed, expected_side, lvl.price,
                                  std::nullopt, "Aggregate quantity mismatch"});
        } else {
            ++res.checks_passed;
        }
    }
}

} // namespace

SnapshotValidationResult SnapshotValidator::validate(const BookSnapshot& snapshot) const {
    SnapshotValidationResult res;

    ++res.checks_performed;
    if (snapshot.schema_version != kSnapshotSchemaVersion ||
        snapshot.book_impl_version != kBookImplVersion) {
        ++res.checks_failed;
        res.status = ValidationStatus::UnsupportedVersion;
        res.issues.push_back({SnapshotOpError::UnsupportedSchemaVersion, std::nullopt,
                              std::nullopt, std::nullopt, "Unsupported snapshot/book version"});
        return res;
    }
    ++res.checks_passed;

    ++res.checks_performed;
    if (snapshot.snapshot_status != "complete") {
        ++res.checks_failed;
        res.status = ValidationStatus::Incomplete;
        res.issues.push_back({SnapshotOpError::ValidationFailed, std::nullopt,
                              std::nullopt, std::nullopt, "Snapshot is not complete"});
        return res;
    }
    ++res.checks_passed;

    std::unordered_set<core::OrderId> seen_orders;
    validate_side(snapshot.bids, sides::BookSide::Bid, seen_orders, res);
    validate_side(snapshot.asks, sides::BookSide::Ask, seen_orders, res);

    res.status = (res.checks_failed == 0) ? ValidationStatus::Valid : ValidationStatus::Invalid;
    return res;
}

} // namespace lob::order_book::snapshot
