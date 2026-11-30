#!/usr/bin/env python3
"""
storage/hbase_sink.py
Big Data Final Project — Sistem Terpadu Pemantauan Spatio-Temporal Karhutla

High-performance Apache HBase operational sink using HappyBase Thrift RPC.
Persists real-time enriched hotspot events from PySpark Structured Streaming
into HBase table 'hotspot' with reverse-chronological composite RowKeys.

Schema:
  Table: hotspot
  RowKey: {grid_id}#{99999999-YYYYMMDD}#{acq_time}#{seq_id}
  Column Families:
    - d: Detection & telemetry (lat, lon, frp, conf, bright_ti4, bright_ti5, scan, track, etc.)
    - g: Spatial grid dimension (grid_id, provinsi, pulau, tingkat_rawan, luas_gambut_ha)
    - a: Early warning alerts (is_critical, alert_level)
"""

import os
import sys
import time
import logging
import argparse
from typing import Any, Dict, Iterable, List, Optional, Tuple, Union

try:
    import happybase
except ImportError:
    happybase = None

# Configure logger
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [HBaseSink] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("HBaseSink")

# Environment & Default Configuration
DEFAULT_HBASE_HOST = os.getenv("HBASE_HOST", "localhost")
DEFAULT_HBASE_PORT = int(os.getenv("HBASE_PORT", "9090"))
DEFAULT_HBASE_TABLE = os.getenv("HBASE_TABLE", "hotspot")
DEFAULT_BATCH_SIZE = int(os.getenv("HBASE_BATCH_SIZE", "500"))
DEFAULT_TIMEOUT_MS = int(os.getenv("HBASE_TIMEOUT_MS", "10000"))
MAX_RETRIES = 5
BASE_RETRY_DELAY = 1.0


def generate_row_key(record: Union[Dict[str, Any], Any]) -> bytes:
    """
    Constructs a composite RowKey for HBase:
        {grid_id}#{99999999-YYYYMMDD}#{acq_time}#{seq_id}

    Lexicographical sort order guarantees reverse-chronological time series
    ordering within each spatial grid cell.
    """
    if hasattr(record, "asDict"):
        record = record.asDict()

    grid_id = str(record.get("grid_id") or "g000000").strip()
    acq_date = str(record.get("acq_date") or "").strip()
    acq_time = str(record.get("acq_time") or "").strip()
    hotspot_id = str(record.get("hotspot_id") or "").strip()

    # Normalize date digits: YYYYMMDD
    clean_date = acq_date.replace("-", "").strip()[:8]
    if clean_date.isdigit() and len(clean_date) == 8:
        rev_date = str(99999999 - int(clean_date))
    else:
        rev_date = "99999999"

    # Normalize time: 4-digit HHMM
    clean_time = acq_time.replace(":", "").strip().zfill(4)[:4]
    if not clean_time:
        clean_time = "0000"

    # Disambiguate sequence ID from composite hotspot_id
    if "#" in hotspot_id:
        seq_id = hotspot_id.split("#")[-1]
    else:
        seq_id = hotspot_id or "0"

    composite_key = f"{grid_id}#{rev_date}#{clean_time}#{seq_id}"
    return composite_key.encode("utf-8")


def format_hotspot_cells(record: Union[Dict[str, Any], Any]) -> Dict[bytes, bytes]:
    """
    Serializes a hotspot record into HBase column family byte qualifiers:
      d: telemetry
      g: spatial grid
      a: alert status
    """
    if hasattr(record, "asDict"):
        record = record.asDict()

    # Derived alert attributes if not already computed
    confidence = str(record.get("confidence") or "nominal").lower()
    try:
        frp_val = float(record.get("frp") or 0.0)
    except (ValueError, TypeError):
        frp_val = 0.0

    if "is_critical" in record:
        is_critical = str(record["is_critical"]).lower() in ("true", "1", "yes")
    else:
        is_critical = (confidence == "high" and frp_val >= 20.0)

    if "alert_level" in record:
        alert_level = str(record["alert_level"]).upper()
    else:
        if frp_val >= 50.0:
            alert_level = "EXTREME"
        elif is_critical:
            alert_level = "HIGH"
        elif frp_val >= 10.0:
            alert_level = "WARNING"
        else:
            alert_level = "NORMAL"

    def _b(val: Any) -> bytes:
        if val is None:
            return b""
        return str(val).encode("utf-8")

    cells: Dict[bytes, bytes] = {
        # Family d: Detection / Telemetry
        b"d:latitude": _b(record.get("latitude")),
        b"d:longitude": _b(record.get("longitude")),
        b"d:bright_ti4": _b(record.get("bright_ti4")),
        b"d:scan": _b(record.get("scan")),
        b"d:track": _b(record.get("track")),
        b"d:acq_date": _b(record.get("acq_date")),
        b"d:acq_time": _b(record.get("acq_time")),
        b"d:satellite": _b(record.get("satellite")),
        b"d:confidence": _b(confidence),
        b"d:bright_ti5": _b(record.get("bright_ti5")),
        b"d:frp": _b(frp_val),
        b"d:daynight": _b(record.get("daynight")),
        b"d:hotspot_id": _b(record.get("hotspot_id")),

        # Family g: Spatial Grid Dimension
        b"g:grid_id": _b(record.get("grid_id")),
        b"g:provinsi": _b(record.get("provinsi", "UNKNOWN")),
        b"g:pulau": _b(record.get("pulau", "UNKNOWN")),
        b"g:tingkat_rawan": _b(record.get("tingkat_rawan", "SEDANG")),
        b"g:luas_gambut_ha": _b(record.get("luas_gambut_ha", "0")),

        # Family a: Early Warning & Alert Status
        b"a:is_critical": b"true" if is_critical else b"false",
        b"a:alert_level": alert_level.encode("utf-8"),
    }
    return cells


class HBaseSink:
    """
    Thread-safe, fault-tolerant HBase client for stream micro-batch ingestion.
    """

    def __init__(
        self,
        host: str = DEFAULT_HBASE_HOST,
        port: int = DEFAULT_HBASE_PORT,
        table_name: str = DEFAULT_HBASE_TABLE,
        batch_size: int = DEFAULT_BATCH_SIZE,
        autoconnect: bool = True,
        auto_create_table: bool = True,
    ):
        if happybase is None:
            raise ImportError("HappyBase is not installed. Run 'pip install happybase thriftpy2'.")

        self.host = host
        self.port = port
        self.table_name = table_name
        self.batch_size = batch_size
        self.auto_create_table = auto_create_table
        self._connection: Optional[happybase.Connection] = None
        self._table: Optional[happybase.Table] = None

        if autoconnect:
            self.connect()

    def connect(self) -> happybase.Connection:
        """Establishes connection to HBase Thrift RPC with retry and backoff."""
        delay = BASE_RETRY_DELAY
        last_exception = None

        for attempt in range(1, MAX_RETRIES + 1):
            try:
                logger.info(f"Connecting to HBase Thrift on {self.host}:{self.port} (attempt {attempt}/{MAX_RETRIES})...")
                self._connection = happybase.Connection(
                    host=self.host,
                    port=self.port,
                    timeout=DEFAULT_TIMEOUT_MS,
                    autoconnect=True,
                )
                # Verify connection liveness
                _ = self._connection.tables()
                logger.info(f"Connected to HBase Thrift on {self.host}:{self.port}")

                if self.auto_create_table:
                    self.ensure_table_exists()

                self._table = self._connection.table(self.table_name)
                return self._connection
            except Exception as e:
                last_exception = e
                logger.warning(f"Connection attempt {attempt} failed: {e}. Retrying in {delay:.1f}s...")
                time.sleep(delay)
                delay *= 2

        raise ConnectionError(f"Failed to connect to HBase Thrift on {self.host}:{self.port} after {MAX_RETRIES} attempts: {last_exception}")

    def close(self):
        """Closes the active HBase connection."""
        if self._connection:
            try:
                self._connection.close()
            except Exception:
                pass
            finally:
                self._connection = None
                self._table = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def is_connected(self) -> bool:
        """Checks if connection is active."""
        if not self._connection:
            return False
        try:
            _ = self._connection.tables()
            return True
        except Exception:
            return False

    def ensure_table_exists(self, recreate: bool = False):
        """Creates table 'hotspot' with column families 'd', 'g', 'a' if not present."""
        if not self._connection:
            self.connect()

        tbl_name_bytes = self.table_name.encode("utf-8")
        tables = self._connection.tables()

        if tbl_name_bytes in tables:
            if recreate:
                logger.warning(f"Recreating table '{self.table_name}'...")
                self._connection.delete_table(self.table_name, disable=True)
            else:
                return

        families = {
            "d": dict(max_versions=1),
            "g": dict(max_versions=1),
            "a": dict(max_versions=1),
        }
        logger.info(f"Creating table '{self.table_name}' with column families: {list(families.keys())}...")
        self._connection.create_table(self.table_name, families)
        logger.info(f"Table '{self.table_name}' successfully created.")

    def put_record(self, record: Union[Dict[str, Any], Any]) -> bytes:
        """Writes a single hotspot record into HBase. Returns the generated RowKey."""
        if not self._table:
            self.connect()

        row_key = generate_row_key(record)
        cells = format_hotspot_cells(record)
        self._table.put(row_key, cells)
        return row_key

    def write_records(
        self,
        records: Iterable[Union[Dict[str, Any], Any]],
        batch_size: Optional[int] = None,
    ) -> int:
        """
        Batch-writes records into HBase using HappyBase Batch API.
        Automatically flushes every `batch_size` records.
        """
        if not self._table:
            self.connect()

        b_size = batch_size or self.batch_size
        written_count = 0
        start_time = time.time()

        try:
            with self._table.batch(batch_size=b_size) as batch:
                for rec in records:
                    rk = generate_row_key(rec)
                    cells = format_hotspot_cells(rec)
                    batch.put(rk, cells)
                    written_count += 1
        except Exception as e:
            logger.error(f"Batch write failed at record {written_count}: {e}. Reconnecting...")
            self.connect()
            raise e

        elapsed = time.time() - start_time
        rate = written_count / elapsed if elapsed > 0 else 0
        logger.info(f"Wrote {written_count} records to '{self.table_name}' in {elapsed:.3f}s ({rate:.1f} rec/s)")
        return written_count

    def write_spark_batch(self, batch_df, batch_id: int) -> int:
        """
        Callback handler designed for PySpark Structured Streaming foreachBatch:
            query = streaming_df.writeStream.foreachBatch(sink.write_spark_batch).start()
        """
        count = batch_df.count()
        if count == 0:
            logger.info(f"[MicroBatch {batch_id}] 0 records received. Skipping HBase write.")
            return 0

        logger.info(f"[MicroBatch {batch_id}] Ingesting {count} records into HBase...")
        rows = [row.asDict() for row in batch_df.collect()]
        written = self.write_records(rows)
        logger.info(f"[MicroBatch {batch_id}] Completed writing {written} records.")
        return written

    def get_hotspot(self, row_key: Union[str, bytes]) -> Optional[Dict[str, str]]:
        """Retrieves a single hotspot record by RowKey. Decodes bytes to strings."""
        if not self._table:
            self.connect()

        if isinstance(row_key, str):
            row_key = row_key.encode("utf-8")

        data = self._table.row(row_key)
        if not data:
            return None

        result: Dict[str, str] = {}
        for k, v in data.items():
            result[k.decode("utf-8")] = v.decode("utf-8")
        return result

    def scan_hotspots(
        self,
        row_prefix: Optional[Union[str, bytes]] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        """
        Performs a prefix scan or range scan on table 'hotspot'.
        Returns a list of decoded hotspot records.
        """
        if not self._table:
            self.connect()

        prefix_bytes = None
        if row_prefix:
            prefix_bytes = row_prefix.encode("utf-8") if isinstance(row_prefix, str) else row_prefix

        results = []
        for key, data in self._table.scan(row_prefix=prefix_bytes, limit=limit):
            row_dict = {"row_key": key.decode("utf-8")}
            for col, val in data.items():
                row_dict[col.decode("utf-8")] = val.decode("utf-8")
            results.append(row_dict)
        return results

    def scan_critical(self, limit: int = 50) -> List[Dict[str, Any]]:
        """Scans hotspots flagged as critical (a:is_critical == 'true')."""
        all_rows = self.scan_hotspots(limit=limit * 5)
        critical_rows = [r for r in all_rows if r.get("a:is_critical") == "true"]
        return critical_rows[:limit]


# Top-Level Spark Helper Function (Avoids Pickling Errors)
def write_to_hbase_batch(
    batch_df,
    batch_id: int,
    host: str = DEFAULT_HBASE_HOST,
    port: int = DEFAULT_HBASE_PORT,
    table_name: str = DEFAULT_HBASE_TABLE,
):
    """
    Stateless function reference for PySpark foreachBatch invocation:
        query = df.writeStream.foreachBatch(write_to_hbase_batch).start()
    """
    with HBaseSink(host=host, port=port, table_name=table_name, autoconnect=True) as sink:
        sink.write_spark_batch(batch_df, batch_id)


# Command-Line Administrative Interface
def main():
    parser = argparse.ArgumentParser(description="HBase Operational Sink Management & CLI Tool")
    parser.add_argument("--host", default=DEFAULT_HBASE_HOST, help="HBase Thrift host")
    parser.add_argument("--port", type=int, default=DEFAULT_HBASE_PORT, help="HBase Thrift port")
    parser.add_argument("--table", default=DEFAULT_HBASE_TABLE, help="Target HBase table")
    parser.add_argument("--init-schema", action="store_true", help="Initialize HBase table schema")
    parser.add_argument("--recreate-table", action="store_true", help="Drop and recreate HBase table")
    parser.add_argument("--health-check", action="store_true", help="Verify HBase Thrift connectivity")
    parser.add_argument("--sample-write", action="store_true", help="Write a sample hotspot and read it back")
    parser.add_argument("--scan", action="store_true", help="Scan and display recent hotspots")
    parser.add_argument("--limit", type=int, default=10, help="Row limit for scan")
    parser.add_argument("--prefix", default=None, help="RowKey prefix filter for scan")
    args = parser.parse_args()

    sink = HBaseSink(
        host=args.host,
        port=args.port,
        table_name=args.table,
        autoconnect=False,
    )

    if args.health_check:
        try:
            sink.connect()
            tables = [t.decode("utf-8") for t in sink._connection.tables()]
            print(f"[+] HEALTHY: Connected to HBase Thrift on {args.host}:{args.port}")
            print(f"    Available tables: {tables}")
            sys.exit(0)
        except Exception as e:
            print(f"[-] UNHEALTHY: Failed to connect to HBase Thrift: {e}")
            sys.exit(1)

    if args.init_schema:
        sink.connect()
        sink.ensure_table_exists(recreate=False)
        print(f"[+] Schema initialized: Table '{args.table}' is ready.")
        sys.exit(0)

    if args.recreate_table:
        sink.connect()
        sink.ensure_table_exists(recreate=True)
        print(f"[+] Table '{args.table}' dropped and recreated.")
        sys.exit(0)

    if args.sample_write:
        sink.connect()
        sample = {
            "hotspot_id": "hs_test_001",
            "grid_id": "g086111",
            "latitude": -3.47306,
            "longitude": 111.92799,
            "bright_ti4": 353.74,
            "scan": 0.39,
            "track": 0.36,
            "acq_date": "2026-09-25",
            "acq_time": "1345",
            "satellite": "N20",
            "confidence": "high",
            "bright_ti5": 303.49,
            "frp": 63.86,
            "daynight": "D",
            "provinsi": "Kalimantan Tengah",
            "pulau": "Kalimantan",
            "tingkat_rawan": "SANGAT_TINGGI",
            "luas_gambut_ha": 3100,
        }
        rk = sink.put_record(sample)
        print(f"[+] Written sample record with RowKey: {rk.decode('utf-8')}")
        read_back = sink.get_hotspot(rk)
        print(f"[+] Read back verification:\n{read_back}")
        sys.exit(0)

    if args.scan:
        sink.connect()
        rows = sink.scan_hotspots(row_prefix=args.prefix, limit=args.limit)
        print(f"[+] Scanned {len(rows)} records from '{args.table}':")
        for idx, r in enumerate(rows, 1):
            print(f"  {idx}. RowKey: {r.get('row_key')}")
            print(f"     Lat/Lon: {r.get('d:latitude')}, {r.get('d:longitude')} | FRP: {r.get('d:frp')} MW | Conf: {r.get('d:confidence')}")
            print(f"     Provinsi: {r.get('g:provinsi')} | Critical: {r.get('a:is_critical')}")
        sys.exit(0)

    parser.print_help()


if __name__ == "__main__":
    main()
