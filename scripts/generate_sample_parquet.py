"""Generate sample Parquet fixtures for M01.01.02 tests and benchmarks."""
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq


def main() -> None:
    out_dir = Path(__file__).resolve().parent.parent / "data" / "parquet"
    out_dir.mkdir(parents=True, exist_ok=True)

    table = pa.table({
        "timestamp": pa.array(
            [1700000000000000000, 1700000000001000000, 1700000000002000000, 1700000000003000000],
            type=pa.timestamp("ns")
        ),
        "symbol": pa.array(["AAPL", "AAPL", "AAPL", "AAPL"], type=pa.string()),
        "price": pa.array([150.25, 150.50, 150.25, 150.50], type=pa.float64()),
        "quantity": pa.array([100, 50, 25, 50], type=pa.int64()),
        "side": pa.array(["BUY", "SELL", "BUY", "SELL"], type=pa.string()),
        "event_type": pa.array(["ADD", "ADD", "MODIFY", "TRADE"], type=pa.string()),
        "order_id": pa.array(["ORD1", "ORD2", "ORD1", None], type=pa.string()),
        "sequence": pa.array([1, 2, 3, 4], type=pa.uint64()),
    })

    pq.write_table(table, out_dir / "sample_l3_events.parquet", compression="snappy")
    print(f"Wrote {out_dir / 'sample_l3_events.parquet'}")


if __name__ == "__main__":
    main()
